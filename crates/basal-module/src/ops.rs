//! The `flow.*` ops and who may call each.
//!
//! | Op | Operator | Local | Owning agent | Another agent | Core |
//! |---|---|---|---|---|---|
//! | `flow.install` | yes, for any author, with the loop override | yes, as the local author, no override, only a flow nobody else wrote, with a digest sink | for itself only, no override | no (a flow another agent wrote is not theirs to replace) | no |
//! | `flow.dry_run` capture | yes | no | yes | no | no |
//! | `flow.dry_run` live | yes | no | no | no | no |
//! | `flow.health` | yes | no | no | no | yes |
//! | `flow.list` | all flows | locally authored flows | own flows | own flows only | no |
//! | `flow.templates` | yes (including a stamped operator app) | no | no | no | yes |
//! | `flow.display` | yes (attested `reserved:callosum` only) | no | no | no | no |
//! | `flow.audience` | no | no | no | no | no (only attested `reserved:plexus`) |
//! | `restore.here` | no | yes, on an unscoped `direct` management route only | no | no | no |
//! | `flow.reconcile` | yes | no | no | no | no |
//! | `flow.drain` | yes | no | no | no | no |
//! | `flow.disable` | yes (including a stamped operator app) | no | yes | no | no |
//! | `flow.enable` | yes (including a stamped operator app) | no | only to undo a disable it made itself | no | no |
//! | `flow.instantiate` | yes, with `agent_id` | no | for itself only | for itself only | yes, with `agent_id` |
//! | `flow.instance.end` | any template instance | no | own template instances | no | any template instance |
//! | `package.register`, `package.supersede` | yes | no | no | no | yes |
//! | `package.get`, `package.catalog_status` | no | no | no | no | yes |
//! | `flow.instance.ensure`, `flow.instance.remove` | no | no | no | no | yes |
//! | `attribution.read` | no | no | no | no | no (only attested `reserved:astrocyte`) |
//!
//! Modules on [`PACKAGE_OWNER_MODULES`] may also register, ensure and remove their
//! own packages. Core may reconcile operator-owned packages, and operator
//! registration does not take ownership of an existing package.
//!
//! The operator is the daemon-attested `reserved:callosum`; a local caller
//! is an unscoped `direct` key-holder, which any local process can be (see
//! [`crate::caller`]). A local caller may ask to install because the install
//! still requires approval; the local caller does not authorize the version.
//! Everything else the operator alone may do refuses it with
//! `operator_attestation_required`, so it can tell that it reached an
//! operator action without the daemon's attestation. The actions of the apps'
//! Flows screens, `flow.disable` and `flow.enable` among them, refuse it with
//! `operator_carrier_required` instead.
//!
//! The owning agent is the author of the flow's approved version (before any
//! version is approved, the author of its installed versions). An owner
//! cannot enable a flow the operator disabled, or one the runtime disabled
//! for sustained saturation: that would let a flow's author undo the
//! operator's stop or the flow's loop protection. The caller
//! comes from the route the daemon stamped ([`crate::caller`]), never from a
//! request field. `restore.here` is narrower still: `BasalHandler` also checks
//! the route's recorded stamp for an unscoped `direct` management route with no
//! `fed-` or `fed:` harness label, so no other route can reach its inventory.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
    time::Duration,
};

use basal_core::card_render::{self, AgentNames};
use basal_core::cards::{Filing, FilingAttempt, FilingOrigin};
use basal_core::display::BOUND_PARAMS;
use basal_core::install_policy::PersonaIntake;
use basal_core::manifest::{Audience, Manifest, ManifestError, duration_ms};
use basal_core::packages::{
    CatalogEnsureOptions, CatalogPinState, InstanceMaker, PackageError, PackageReconciler,
    PackageRegistrar,
};
use basal_core::persona::{Persona, PersonaSource, PersonaStatus};
use basal_core::templates::InstanceLifetimeRequest;
use basal_core::{Actor, CoreError, InstallError, InstallRequest, PreviewSelection, Resolution};
use basal_host::consent::{InstallKind, PreparedStatement};
use basal_host::core_consent::{
    FLEET_STATEMENT_CARD_UNSUPPORTED_MESSAGE, SECRET_CARD_UNSUPPORTED,
    SECRET_CARD_UNSUPPORTED_MESSAGE,
};
use basal_host::transport::WireError;
use basal_host::{ConsentError, HostOutcome, InstallCard};
use basal_proto::{JsonText, Settlement};
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use rusqlite::OptionalExtension;
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::caller::{CORE_MODULE, Caller, OPERATOR_MODULE, PACKAGE_OWNER_MODULES};
use crate::card::{self, CardInput, code_hash_hex};
use crate::dryrun::{DryRunError, DryRunRequest, DryRunner, DryTrigger, Mode};
use crate::fatal::{Fatal, install_is_storage, is_storage};
use crate::flow_causes::{self, Fact, Stage};
use crate::module::Module;

#[path = "copy_display.rs"]
mod copy_display;
#[path = "moved_flows.rs"]
pub(crate) mod moved_flows;
#[path = "phone_flows.rs"]
mod phone_flows;
#[cfg(test)]
pub(crate) mod restore_request;
#[cfg(test)]
mod restored_resume_tests;

#[derive(Default)]
pub(crate) struct FlowListText {
    /// Template instances that the reply leaves out because they are over.
    pub(crate) over_instances: usize,
    pub(crate) names: BTreeMap<String, String>,
    /// Why a flow that came with a move doesn't run yet.
    pub(crate) waiting: BTreeMap<String, String>,
    /// Copies that Agent Coordination keeps and whose values the agent sets by
    /// instantiating their template.
    pub(crate) settable: BTreeMap<String, SettableCopy>,
    pub(crate) templates: Vec<String>,
}

pub(crate) struct SettableCopy {
    pub(crate) template: String,
    pub(crate) values: Value,
}

#[path = "attribution.rs"]
mod attribution;

/// A refusal or failure, as the op's error frame carries it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpError {
    pub code: String,
    pub message: String,
    pub detail: Option<Value>,
}

impl OpError {
    pub(crate) fn new(code: &str, message: impl Into<String>) -> Self {
        Self {
            code: code.to_owned(),
            message: message.into(),
            detail: None,
        }
    }

    pub(crate) fn restore_pending() -> Self {
        Self::new(
            "restore_pending",
            "Automations is waiting for review after a restore. Try again after the review.",
        )
        .with_detail(Some(json!({"retryable": true})))
    }

    fn with_detail(mut self, detail: Option<Value>) -> Self {
        self.detail = detail;
        self
    }

    /// The refusal of `op` for `caller`. A plain local route has neither the
    /// operator's nor core's daemon attestation, so management refusals use a
    /// distinct code for it rather than treating it as another module. An
    /// stamped operator app is still a `direct` route without that
    /// attestation, so ops that do not admit it refuse it the same way.
    pub(crate) fn not_permitted(op: &str, caller: &Caller) -> Self {
        if matches!(caller, Caller::Local | Caller::OperatorApp) {
            return Self::operator_attestation_required(&format!("calling {op}"));
        }
        Self::new(
            "not_permitted",
            format!("{} may not call {op}", caller.label()),
        )
    }

    /// A local caller asked for something only the operator may do. The
    /// operator is the route the daemon attests as `reserved:callosum`; a
    /// `direct` route cannot be told apart from any other local process.
    fn operator_attestation_required(what: &str) -> Self {
        Self::new(
            "operator_attestation_required",
            format!(
                "{what} is the operator's alone, and only a route the daemon attests as reserved:{OPERATOR_MODULE} is the operator"
            ),
        )
    }
}

impl std::fmt::Display for OpError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}

pub type OpResult = Result<Value, OpError>;

fn unknown_management(method: &str) -> OpError {
    OpError::new(
        "unknown_method",
        format!("basal serves no op {method:?}; see its management manifest"),
    )
}

fn decode_persona<'de, D: serde::Deserializer<'de>>(de: D) -> Result<Option<Persona>, D::Error> {
    let persona = Persona::deserialize(de)?;
    let valid_name = |text: &str| {
        (1..=64).contains(&text.len())
            && text
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b':' | b'-'))
    };
    let valid_source = match &persona.source {
        PersonaSource::Module { module } => valid_name(module),
        PersonaSource::Catalog {
            catalog_install_id,
            publisher,
        } => valid_name(catalog_install_id) && valid_name(publisher),
        PersonaSource::Person {} => true,
        PersonaSource::Agent { agent_id } => phone_flows::stable_agent_id(agent_id),
    };
    if !valid_source {
        return Err(serde::de::Error::custom("invalid persona source"));
    }
    if !(1..=64).contains(&persona.id.len())
        || !persona.id.bytes().all(|b| {
            b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'_' | b'.' | b'-')
        })
    {
        return Err(serde::de::Error::custom("invalid persona id"));
    }
    if persona.digest.len() != 64
        || !persona
            .digest
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(serde::de::Error::custom(
            "persona digest must be 64 lowercase hex bytes",
        ));
    }
    Ok(Some(persona))
}

fn persona_refusal(mut error: OpError, status: PersonaStatus) -> OpError {
    let detail = error.detail.get_or_insert_with(|| json!({}));
    if detail.get("persona").is_none() {
        detail["persona"] = json!(status);
    }
    error
}

fn add_persona_if_sent(error: OpError, sent: bool) -> OpError {
    if sent {
        persona_refusal(error, PersonaStatus::default())
    } else {
        error
    }
}

fn consent_unavailable(message: &str) -> OpError {
    OpError::new(
        "consent_unavailable",
        format!("{message}; install again to retry"),
    )
    .with_detail(Some(json!({"retryable":true})))
}

fn secret_card_unsupported(message: &str) -> OpError {
    OpError::new(SECRET_CARD_UNSUPPORTED, message).with_detail(Some(json!({"retryable":false})))
}

fn consent_refusal(error: ConsentError) -> OpError {
    match error {
        ConsentError::Secret {
            code,
            retryable,
            vault_message,
            vault_detail,
        } => {
            let message = match vault_message {
                Some(message) => format!("the vault refused this flow's key approval: {message}"),
                None => "vault approval is required before installation".into(),
            };
            let mut detail = json!({"retryable":retryable});
            if let Some(vault_detail) = vault_detail {
                detail["vault"] = vault_detail;
            }
            OpError::new(&code, message).with_detail(Some(detail))
        }
        other => consent_unavailable(&other.to_string()),
    }
}

/// What a failed vault request means for a card that Basal files by itself.
enum VaultFailure<'a> {
    /// Asking again can't succeed, for example because the key is gone.
    Final(&'a str),
    /// The vault holds nothing from this request, and asking again can succeed.
    NothingPrepared,
    /// Nobody knows whether the vault prepared something.
    Unclear,
}

fn vault_failure(error: &ConsentError) -> VaultFailure<'_> {
    match error {
        ConsentError::Secret {
            code, retryable, ..
        } if !*retryable || code == "secret_vault_choice_required" => VaultFailure::Final(code),
        ConsentError::Secret { .. } | ConsentError::NeverSent(_) => VaultFailure::NothingPrepared,
        _ => VaultFailure::Unclear,
    }
}

/// Whether a refusal that `vault_failure` calls final describes how things stand
/// now and not the key: Approvals or the vault isn't listed yet or doesn't know
/// this kind of approval yet (`secret_card_unsupported`), the two read the
/// request differently until one of them is updated (`secret_statement_mismatch`),
/// or the vault is still being set up or has just changed its mode. Basal goes on
/// asking for the automation then, because nobody else would.
fn may_pass(code: &str) -> bool {
    matches!(
        code,
        SECRET_CARD_UNSUPPORTED
            | "secret_statement_mismatch"
            | "secret_setup_incomplete"
            | "mode_changed"
    )
}

/// The keys of one automation are in two vaults, so no card can show them all.
const SECRET_CARD_SPANS_VAULTS: &str = "secret_card_spans_vaults";

/// Why a card that the filing worker sends by itself didn't go out.
#[derive(Debug)]
pub(crate) struct SendFailure {
    pub(crate) error: OpError,
    /// The vault was asked for the card's statements, and none could be stored.
    /// Such a try writes to the store each time.
    pub(crate) at_vault: bool,
}

impl SendFailure {
    fn at_vault(error: OpError) -> Self {
        Self {
            error,
            at_vault: true,
        }
    }
}

impl From<OpError> for SendFailure {
    fn from(error: OpError) -> Self {
        Self {
            error,
            at_vault: false,
        }
    }
}

/// Tells the installing agent why a flow that a setting could have approved
/// waits for a card, so that it doesn't try again under another id.
pub(crate) const REMOVED_BEFORE_NOTE: &str = "The operator removed this automation before, so it runs again only if they approve this card. Don't install it under another id.";

/// Tells the installing agent that a version approved before the operator
/// removed its flow doesn't run, although the reply calls it approved.
pub(crate) const STAYS_REMOVED_NOTE: &str = "The operator removed this automation, and this version stays removed. Install a new version to ask them for it again.";

/// The registered names that an install card shows.
#[derive(Clone, Copy)]
enum CardNames<'a> {
    /// The agents that an automation's manifest lists by id.
    Flow(&'a AgentNames),
    /// The one agent that a catalog copy runs as.
    Copy(&'a str),
}

struct CardVersions {
    manifest: String,
    script: String,
    connect_ref: Option<String>,
    earlier: bool,
    approved: Option<(String, String)>,
}

// The sweep reports only versions still pending at its last read. A send by
// this sweep is `filed`; a previously sent, undecided card is `card_raised`.
// An already declined card is `declined`, a superseded version is `stale`,
// and a concurrent off is `deferred_persona_off`. Failures keep their codes.
enum PersonaCardOutcome {
    Filed,
    CardRaised,
    Declined,
    Stale,
    DeferredPersonaOff,
    Failed(String),
}

impl PersonaCardOutcome {
    fn code(&self) -> &str {
        match self {
            Self::Filed => "filed",
            Self::CardRaised => "card_raised",
            Self::Declined => "declined",
            Self::Stale => "stale",
            Self::DeferredPersonaOff => "deferred_persona_off",
            Self::Failed(code) => code,
        }
    }
}

pub(crate) struct InstallFiler {
    pub(crate) rt: basal_core::Runtime,
    pub(crate) dry: Arc<DryRunner>,
    pub(crate) consent: Arc<dyn basal_host::Consent>,
    pub(crate) catalog: Arc<dyn basal_host::Catalog>,
    pub(crate) fatal: Fatal,
    /// The approval settings and the way to other modules, for installs that
    /// Basal makes by itself.
    pub(crate) install_settings: Mutex<Arc<basal_host::install_settings::DaemonInstallSettings>>,
    pub(crate) transport: Arc<dyn basal_host::transport::Transport>,
    /// One preparer/sender per store, shared with interactive installs.
    pub(crate) serial: Mutex<()>,
}

pub(crate) struct FlowFilingRequester<'a> {
    pub(crate) author: card_render::Author<'a>,
    pub(crate) origin: FilingOrigin<'a>,
}

impl CardVersions {
    fn render<'a>(
        &'a self,
        attempt: &'a FilingAttempt,
        catalog: &'a [Value],
    ) -> card_render::CardInput<'a> {
        card_render::CardInput {
            version: card_render::Version {
                manifest_json: &self.manifest,
                script: &self.script,
            },
            history: card_render::History {
                has_earlier_version: self.earlier,
                approved: self
                    .approved
                    .as_ref()
                    .map(|(manifest, script)| card_render::Version {
                        manifest_json: manifest,
                        script,
                    }),
            },
            attempt: attempt.attempt,
            install_id: &attempt.install_id,
            provider: &attempt.provider,
            catalog,
        }
    }
}

/// The agent that a stored install card names as the flow's author, if any.
fn writing_agent(card: &basal_core::cards::CardRecord) -> Option<&str> {
    let fields: Value = serde_json::from_str(&card.card).ok()?;
    let wire = &fields["wire_author"];
    (wire["scope"].is_string() || wire["agent_id"].is_string()).then_some(card.author.as_str())
}

fn invalid_params(e: impl std::fmt::Display) -> OpError {
    OpError::new("invalid_params", e.to_string())
}

/// A failed read of core's agent registry: retryable, never a verdict that
/// the agent is unknown.
fn agent_registry_unavailable(error: &basal_host::transport::WireError) -> OpError {
    OpError::new(
        basal_host::catalog::AGENT_REGISTRY_UNAVAILABLE,
        format!("core's agent registry could not be read: {error}"),
    )
    .with_detail(Some(json!({"retryable": true})))
}

impl InstallFiler {
    /// Refuses a change to `agent`'s flows while the agent is moving to
    /// another computer (`agent_moving`, retryable), after it moved
    /// (`agent_moved`), or while it is archived (`agent_archived`): a flow
    /// created or enabled here then would be left out of the move, or run
    /// beside the copy that now runs elsewhere, or change the archived copy
    /// a restore on this computer reopens.
    fn refuse_moving(&self, agent: &str) -> Result<(), OpError> {
        self.refuse_moving_for(agent, None)
    }

    fn refuse_moving_for(&self, agent: &str, caller: Option<&Caller>) -> Result<(), OpError> {
        use basal_core::agent_move::{self, Hold};

        let reported = |error, fact| match caller {
            Some(caller) => flow_causes::error(caller, error, fact, Stage::BeforeChange),
            None => error,
        };
        let (hold, holder_box) = self
            .rt
            .store()
            .read(|c| {
                let hold = agent_move::hold(c, agent)?;
                let holder_box = match &hold {
                    Some(Hold::Moved { cut_id, .. }) => {
                        crate::agent_data::released_holder_box(c, cut_id)?
                    }
                    _ => None,
                };
                Ok((hold, holder_box))
            })
            .map_err(|e| reported(self.core_error(e), Fact::ReadFailed))?;
        match hold {
            None => Ok(()),
            Some(Hold::Frozen { .. }) => Err(reported(agent_moving(agent), Fact::AgentMoving)),
            Some(Hold::Moved { .. }) => {
                let mut detail = json!({"agent_id": agent});
                let destination = if let Some(holder_box) = holder_box {
                    let destination = format!(" ({holder_box})");
                    detail["holder_box"] = json!(holder_box);
                    destination
                } else {
                    String::new()
                };
                Err(reported(OpError::new(
                    "agent_moved",
                    format!("agent {agent} has moved to another computer{destination}; its flows run there now"),
                )
                .with_detail(Some(detail)), Fact::AgentMoved))
            }
            Some(Hold::Archived { archive, .. }) => Err(reported(OpError::new(
                "agent_archived",
                format!(
                    "agent {agent} is archived ({archive}); bring the Fonso back to change its flows"
                ),
            )
            .with_detail(Some(json!({"agent_id": agent, "archive_id": archive}))), Fact::AgentArchived)),
        }
    }

    /// A core error as an op error. A storage failure also raises the fatal
    /// latch, which ends the process.
    fn core_error(&self, e: CoreError) -> OpError {
        if is_storage(&e) {
            self.fatal.raise(e.to_string());
            return OpError::new("store_failure", e.to_string());
        }
        match e {
            CoreError::NoSuchRun(r) => OpError::new("not_found", format!("no run {r}")),
            CoreError::WrongState { .. } => OpError::new("wrong_state", e.to_string()),
            CoreError::Invalid(m) => OpError::new("invalid_params", m),
            // Without a hold now, the move was given up since: a retry succeeds.
            CoreError::AgentHeld(agent) => self
                .refuse_moving(&agent)
                .err()
                .unwrap_or_else(|| agent_moving(&agent)),
            CoreError::RestoreHomePending => OpError::new("restore_pending", e.to_string())
                .with_detail(Some(json!({"retryable": true}))),
            CoreError::Unavailable(m) => OpError {
                code: "core_unavailable".into(),
                message: m,
                detail: Some(json!({"retryable": true})),
            },
            other => OpError::new("internal", other.to_string()),
        }
    }

    fn install_error(&self, e: InstallError) -> OpError {
        if install_is_storage(&e) {
            let text = e.to_string();
            self.fatal.raise(text.clone());
            return OpError::new("store_failure", text);
        }
        match e {
            InstallError::FlowIdTaken(id) => OpError::new(
                "flow_id_taken",
                format!("{id} is registered as a package or template"),
            ),
            InstallError::Manifest(ref error @ ManifestError::ExplanationRequired) => {
                OpError::new("explanation_required", error.to_string())
            }
            InstallError::Manifest(ref error @ ManifestError::ChangesRequired) => {
                OpError::new("changes_required", error.to_string())
            }
            InstallError::Manifest(ref error @ ManifestError::ApprovalTextTooLong { .. }) => {
                OpError::new("approval_text_too_long", error.to_string())
            }
            InstallError::Manifest(ManifestError::SecretsRequireFlowInstall) => OpError::new(
                "secrets_require_flow_install",
                ManifestError::SecretsRequireFlowInstall.to_string(),
            ),
            InstallError::Manifest(ManifestError::SecretIntake { code, reason }) => {
                OpError::new(code, reason)
            }
            InstallError::Manifest(ref error @ ManifestError::LlmGrantRemoved) => {
                OpError::new("llm_grant_removed", error.to_string())
            }
            InstallError::Manifest(ManifestError::Notice { code, ref reason }) => {
                OpError::new(code, reason.clone())
            }
            InstallError::Manifest(ManifestError::CombinedTriggerAt) => {
                OpError::new("trigger_combined_at", e.to_string())
            }
            InstallError::Manifest(ManifestError::OnCreateRequiresTemplate) => {
                OpError::new("trigger_on_create_requires_template", e.to_string())
            }
            InstallError::Manifest(ManifestError::InvalidEnds) => {
                OpError::new("invalid_ends", e.to_string())
                    .with_detail(Some(json!({"field":"ends"})))
            }
            InstallError::Manifest(ManifestError::EndsRequiresTemplate) => {
                OpError::new("ends_requires_template", e.to_string())
                    .with_detail(Some(json!({"field":"ends"})))
            }
            InstallError::Manifest(ManifestError::TriggerKinds { .. }) => {
                OpError::new("trigger_kinds", e.to_string())
            }
            InstallError::Manifest(ManifestError::ParamsRequirePackage { ref field }) => {
                OpError::new("params_require_package", e.to_string())
                    .with_detail(Some(json!({"field":field})))
            }
            InstallError::Manifest(ManifestError::TemplatePlaceholderInvalid { ref field }) => {
                OpError::new("template_placeholder_invalid", e.to_string())
                    .with_detail(Some(json!({"field":field})))
            }
            InstallError::Manifest(ManifestError::TemplateBoundInvalid { ref field, .. }) => {
                OpError::new("template_bound_invalid", e.to_string())
                    .with_detail(Some(json!({"field":field})))
            }
            InstallError::Manifest(ManifestError::ForTargetRequiresAudience) => {
                OpError::new("for_target_requires_audience", e.to_string())
            }
            InstallError::Manifest(ManifestError::RunBoundExceedsAudienceLimit) => {
                OpError::new("run_bound_exceeds_audience_limit", e.to_string())
            }
            InstallError::Manifest(ManifestError::AudienceSinkNamed) => {
                OpError::new("audience_sink_named", e.to_string())
            }
            InstallError::Manifest(ManifestError::AudienceFactsRequiresGlobal) => {
                OpError::new("audience_facts_requires_global", e.to_string())
            }
            InstallError::Manifest(ManifestError::AudienceFactsPrivateText) => {
                OpError::new("audience_facts_private_text", e.to_string())
            }
            InstallError::Manifest(ManifestError::AudienceFactsMixedTargets) => {
                OpError::new("audience_facts_mixed_targets", e.to_string())
            }
            InstallError::Manifest(ManifestError::AudiencePlaceholderWithoutAudience) => {
                OpError::new("audience_placeholder_without_audience", e.to_string())
            }
            InstallError::UnknownWorkspace(id) => {
                OpError::new("unknown_workspace", format!("no workspace {id}"))
            }
            InstallError::WorkspaceRegistryUnavailable(reason) => {
                OpError::new("workspace_registry_unavailable", reason)
            }
            InstallError::AgentRegistryUnavailable(reason) => OpError::new(
                basal_host::catalog::AGENT_REGISTRY_UNAVAILABLE,
                format!("core's agent registry could not be read: {reason}"),
            )
            .with_detail(Some(json!({"retryable": true}))),
            InstallError::AgentRetired {
                flow_id,
                retirement,
            } => OpError::new(
                "agent_retired",
                format!("flow {flow_id} involves a retired agent"),
            )
            .with_detail(serde_json::from_str(&retirement).ok()),
            InstallError::IdentityUnavailable => OpError::new(
                "identity_unavailable",
                "the agent's identity could not be confirmed; try again",
            )
            .with_detail(Some(json!({"retryable":true}))),
            InstallError::ModelCostCapRequired { module, op } => OpError::new(
                "model_cost_cap_required",
                format!("{module}.{op} requires model_cost_usd caps"),
            ),
            InstallError::ModelToolUntagged { module, op } => OpError::new(
                "model_tool_untagged",
                format!("{module}.{op} requires max_cost_usd but has no recognized model tool tag"),
            ),
            InstallError::ToolContractUnreadable { module, op, reason } => OpError::new(
                "tool_contract_unreadable",
                format!("{module}.{op}: {reason}"),
            ),
            InstallError::FlowOpNotServed {
                module,
                op,
                surface,
                allowed,
                reason,
            } => {
                let surface = match surface {
                    basal_host::subc_catalog::Surface::Management => "management",
                    basal_host::subc_catalog::Surface::Tool => "tool",
                };
                let mut message = format!("{module}.{op} is not served to flows: {reason}");
                let mut detail = json!({"module":module,"op":op,"surface":surface});
                if let Some(allowed) = allowed {
                    message.push_str(&format!("; allowed management ops: {allowed:?}"));
                    detail["allowed"] = json!(allowed);
                }
                OpError::new("flow_op_not_served", message).with_detail(Some(detail))
            }
            InstallError::SelfRequiresPackage => OpError::new(
                "self_requires_package",
                "$self is available only in package manifests",
            ),
            InstallError::PluginNeedsFonso { module, op } => OpError::new(
                "plugin_needs_fonso",
                format!(
                    "{module}.{op} is a plugin tool, and plugins can be used only by a flow that belongs to one Fonso; this flow belongs to none"
                ),
            )
            .with_detail(Some(json!({"module":module,"op":op}))),
            InstallError::NotOwner { .. }
            | InstallError::NotYourDisable { .. }
            | InstallError::WaitsAfterMove { .. }
            | InstallError::RestoredApprovalRequired => {
                OpError::new("not_permitted", e.to_string())
            }
            InstallError::RestoredVersionRemoved => OpError::new("not_permitted", STAYS_REMOVED_NOTE),
            InstallError::ForeignAgentTarget {
                field,
                agent,
                author,
            } => OpError::new(
                "foreign_agent_target",
                format!(
                    "{field} names agent {agent}; an agent-owned flow may name only its author {author}"
                ),
            ),
            InstallError::AudienceIdNotStable { written, stable } => OpError::new(
                "audience_id_not_stable",
                format!("audience.id {written:?} is a name; use the agent's stable id {stable:?}"),
            )
            .with_detail(Some(json!({"written": written, "stable": stable}))),
            InstallError::UnknownEvent {
                module,
                name,
                version,
            } => OpError::new(
                "event_not_declared",
                format!(
                    "event {module}.{name} v{version} is not catalogued; an events trigger requires a published declaration"
                ),
            ),
            InstallError::UnknownEventHeader {
                module,
                name,
                version,
                key,
            } => OpError::new(
                "event_header_not_declared",
                format!("header {key} is not declared for event {module}.{name} v{version}"),
            ),
            InstallError::NoSuchFlow(f) => OpError::new("not_found", format!("no flow {f}")),
            InstallError::FlowRemoved(f) => {
                OpError::new("flow_removed", format!("flow {f} is removed"))
            }
            InstallError::CatalogCheckPending => OpError::new("restore_pending", e.to_string())
                .with_detail(Some(json!({"retryable":true}))),
            InstallError::CatalogPinNotInstalled => {
                OpError::new("version_not_approved", e.to_string())
                    .with_detail(Some(json!({"reason":"not_installed"})))
            }
            InstallError::PersonaOff(f) => {
                OpError::new("persona_off", format!("the persona for flow {f} is off"))
            }
            InstallError::ManagedByCore(f) => {
                OpError::new("managed_by_core", format!("flow {f} is managed by core"))
            }
            // Refused with the loop rule's `install_refused` code, plus a detail
            // saying the tool's emits_events declaration was unreadable rather
            // than absent or true, so the operator knows a retry may succeed.
            InstallError::LoopRuleDeclarationUnreadable {
                ref module, ref op, ..
            } => OpError::new("install_refused", e.to_string()).with_detail(Some(json!({
                "module": module,
                "op": op,
                "emits_events": "unreadable",
                "retryable": true,
            }))),
            InstallError::Store(inner) => self.core_error(inner),
            other => OpError::new("install_refused", other.to_string()),
        }
    }
}

pub(crate) enum ManagementAccess {
    Ordinary,
    HeldCatalog,
}

impl Module {
    pub(crate) fn guard_management(
        &self,
        method: &str,
        catalog_route: Option<&crate::serve::CatalogConsumerRoute>,
    ) -> Result<ManagementAccess, OpError> {
        use basal_core::RestoreHold;
        match self.rt.store().restore_hold() {
            RestoreHold::Absent => return Ok(ManagementAccess::Ordinary),
            RestoreHold::Held(_)
                if catalog_route.is_some()
                    && matches!(
                        method,
                        "catalog_consumer.check" | "catalog_consumer.prefetch"
                    ) =>
            {
                return Ok(ManagementAccess::HeldCatalog);
            }
            RestoreHold::Held(_)
                if matches!(
                    method,
                    "flow.overview"
                        | "flow.details"
                        | crate::overview_watch::METHOD
                        | "flow.health"
                        | "restore.here"
                ) =>
            {
                return Ok(ManagementAccess::Ordinary);
            }
            _ => {}
        }
        // Keep the ordinary refusal for methods with no declared operation.
        if crate::manifest::OPERATIONS.iter().any(|op| op.0 == method) {
            Err(OpError::restore_pending())
        } else {
            Err(unknown_management(method))
        }
    }

    pub(crate) fn paused_words(&self, flow_id: &str) -> Result<String, OpError> {
        self.rt
            .paused_words(flow_id)
            .map_err(|e| self.core_error(e))
    }

    fn core_error(&self, e: CoreError) -> OpError {
        self.install_filer.core_error(e)
    }

    fn install_error(&self, e: InstallError) -> OpError {
        self.install_filer.install_error(e)
    }

    fn flow_change_error(&self, caller: &Caller, error: InstallError) -> OpError {
        match error {
            InstallError::Store(CoreError::RestoreHomePending) => {
                return self.core_error(CoreError::RestoreHomePending);
            }
            InstallError::Revoked { .. } => {
                return OpError::new("version_revoked", error.to_string());
            }
            InstallError::CatalogCheckPending
            | InstallError::CatalogPinNotInstalled
            | InstallError::RestoredApprovalRequired => {
                return self.install_error(error);
            }
            _ => {}
        }
        if let InstallError::Store(CoreError::AgentHeld(agent)) = error {
            // The transaction saw a hold that began after the preflight.
            // Reuse the legacy read that distinguishes a move from an archive.
            return self
                .install_filer
                .refuse_moving_for(&agent, Some(caller))
                .err()
                .unwrap_or_else(|| {
                    flow_causes::error(
                        caller,
                        agent_moving(&agent),
                        Fact::AgentMoving,
                        Stage::BeforeChange,
                    )
                });
        }
        let (fact, stage) = match &error {
            InstallError::NoSuchFlow(_) => (Fact::NotFound, Stage::BeforeChange),
            InstallError::FlowRemoved(_) => (Fact::Removed, Stage::BeforeChange),
            InstallError::PersonaOff(_) => (Fact::PersonaOff, Stage::BeforeChange),
            InstallError::ManagedByCore(_) => (Fact::ManagedCopy, Stage::BeforeChange),
            InstallError::AgentRetired { .. } => (Fact::AgentRetired, Stage::BeforeChange),
            _ => (Fact::ChangeUnknown, Stage::ChangeMayHaveHappened),
        };
        flow_causes::error(caller, self.install_error(error), fact, stage)
    }

    /// Runs one op for `caller`.
    pub fn handle(&self, caller: &Caller, method: &str, params: Value) -> OpResult {
        self.handle_management(caller, method, params, None)
    }

    pub(crate) fn handle_management(
        &self,
        caller: &Caller,
        method: &str,
        params: Value,
        catalog_route: Option<&crate::serve::CatalogConsumerRoute>,
    ) -> OpResult {
        if method != "diagnostics.findings"
            && let ManagementAccess::HeldCatalog = self.guard_management(method, catalog_route)?
        {
            // Refusal text can include package names and raw transport errors.
            return self.op_catalog_consumer(caller, method, params, ManagementAccess::HeldCatalog);
        }
        let result = match method {
            "attribution.read" => self.op_attribution_read(caller, params),
            "diagnostics.findings" => {
                if matches!(caller, Caller::Operator | Caller::Core) {
                    self.guard_management(method, None)?;
                    self.diagnostics_findings(params)
                } else {
                    Err(OpError::not_permitted(method, caller))
                }
            }
            "package.register"
            | "package.supersede"
            | "package.get"
            | "flow.instance.ensure"
            | "flow.instance.remove" => self.op_package(caller, method, params),
            "package.catalog_status" => self.op_package_catalog_status(caller, params),
            "catalog_consumer.check" | "catalog_consumer.prefetch" => {
                self.op_catalog_consumer(caller, method, params, ManagementAccess::Ordinary)
            }
            "flow.instantiate" => {
                return self
                    .handle_instantiate(caller, params)
                    .map(|(reply, _)| reply);
            }
            "flow.instance.end" => self.op_end_instance(caller, params),
            "flow.instance.live" => self.op_live_instances(caller, params),
            "restore.here" => {
                // Skip `trace_refusal`: its caller label and serde error text
                // could record caller ids or rejected parameter names.
                return self.op_restore_here(caller, params);
            }
            "events_get" => self.op_events_get(caller, params),
            "flow.revoked_install_ids" => self.op_revoked_install_ids(caller, params),
            "flow.install" => self.op_install(caller, params),
            "flow.install_status" => self.op_install_status(caller, params),
            "flow.dry_run" => self.op_dry_run(caller, params),
            "flow.health" => self.op_health(caller, params),
            "flow.overview" => self.op_overview(caller, params),
            "flow.details" => self.op_details(caller, params),
            "flow.templates" => self.op_templates(caller, params),
            "flow.display" => self.op_display(caller, params),
            "flow.uninstall" => self.op_uninstall(caller, params),
            "flow.audience" => self.op_audience(caller, params),
            "flow.private_content_providers" => self.op_private_content_providers(caller, params),
            "flow.list" => {
                return self
                    .handle_flow_list(caller, params, false)
                    .map(|(reply, _)| reply);
            }
            "flow.reconcile" => self.op_reconcile(caller, params),
            "flow.drain" => self.op_drain(caller, params),
            "flow.disable" => self.op_disable(caller, params),
            "flow.enable" => self.op_enable(caller, params),
            "flow.persona.switch" => self.op_persona_switch(caller, params),
            other => Err(unknown_management(other)),
        };
        trace_refusal(caller, method, &result);
        result
    }

    /// The flow's owner, or before any approval the authors of its
    /// installed versions. Empty for a flow basal does not know.
    fn owners(&self, flow_id: &str) -> Result<Vec<String>, OpError> {
        let record = self.rt.flow(flow_id).map_err(|e| self.core_error(e))?;
        if let Some(owner) = record.and_then(|r| r.owner) {
            return Ok(vec![owner]);
        }
        self.rt
            .store()
            .read(|c| {
                let mut stmt = c.prepare(
                    "SELECT DISTINCT author FROM installs WHERE flow_id = ?1 ORDER BY author",
                )?;
                let authors = stmt
                    .query_map([flow_id], |r| r.get::<_, String>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(authors)
            })
            .map_err(|e| self.core_error(e))
    }

    fn refuse_waiting(&self, agent: &str) -> Result<(), OpError> {
        let error = match self.agent_data.waiting_for(agent) {
            Ok(status) if !status.waiting => return Ok(()),
            Ok(_) => OpError::new(
                "agent_data_waiting",
                format!("agent {agent}'s flows are not available here yet; retry later"),
            ),
            Err(_) => OpError::new(
                "agent_data_check_unavailable",
                "Automations could not ask Agents and Projects whether this Fonso's automations are still arriving; retry later",
            ),
        };
        Err(error.with_detail(Some(json!({"agent_id": agent, "retryable": true}))))
    }

    /// See [`InstallFiler::refuse_moving`]. The write itself repeats the check,
    /// because a move can begin after this one.
    fn refuse_moving(&self, agent: &str) -> Result<(), OpError> {
        self.install_filer.refuse_moving(agent)
    }

    /// [`Self::refuse_moving`] for the agent `flow_id` belongs to, decided by
    /// the same rule that picks the flows a move carries: its owner, or
    /// before any approval the single author of its versions.
    pub(crate) fn refuse_moving_flow(&self, flow_id: &str) -> Result<(), OpError> {
        self.refuse_moving_flow_for(flow_id, None)
    }

    fn refuse_moving_flow_for(
        &self,
        flow_id: &str,
        caller: Option<&Caller>,
    ) -> Result<(), OpError> {
        let agent = self
            .rt
            .store()
            .read(|c| basal_core::agent_move::flow_agent(c, flow_id))
            .map_err(|e| {
                let error = self.core_error(e);
                match caller {
                    Some(caller) => {
                        flow_causes::error(caller, error, Fact::ReadFailed, Stage::BeforeChange)
                    }
                    None => error,
                }
            })?;
        match agent {
            Some(agent) => self.install_filer.refuse_moving_for(&agent, caller),
            None => Ok(()),
        }
    }

    fn owns(&self, agent: &str, flow_id: &str) -> Result<bool, OpError> {
        let owners = self.owners(flow_id)?;
        Ok(!owners.is_empty() && owners.iter().all(|o| o == agent))
    }

    // ---- restore.here --------------------------------------------------

    fn op_restore_here(&self, caller: &Caller, params: Value) -> OpResult {
        if *caller != Caller::Local {
            return Err(restore_here_not_permitted());
        }
        if !params.as_object().is_some_and(|object| object.is_empty()) {
            return Err(OpError::new(
                "invalid_params",
                "restore.here takes an empty object",
            ));
        }
        let now_ms = self.rt.config().clock.now_ms();
        // Classify inside the closure while SQLite's typed error is intact:
        // `Store::read` itself only carries `CoreError`, which would erase
        // SQLite's codes. Never go through `core_error` (which latches a fatal
        // store failure and formats database error text into an error frame).
        let read: basal_core::Result<RestoreHereRead> = self.rt.store().read(|conn| {
            Ok(
                match basal_core::restore_inventory::read_restore_loss_inventory(conn, now_ms) {
                    Ok(inventory) => RestoreHereRead::Inventory(inventory),
                    Err(error) => RestoreHereRead::Failed(restore_here_read_failure(error)),
                },
            )
        });
        let inventory = match read.unwrap_or(RestoreHereRead::Failed(
            RestoreHereReadFailure::StoreFailure,
        )) {
            RestoreHereRead::Inventory(inventory) => inventory,
            RestoreHereRead::Failed(failure) => return restore_here_failure_result(failure),
        };
        restore_here_rows(inventory.ids)
    }

    // ---- packages and instances ---------------------------------------

    fn op_live_instances(&self, caller: &Caller, params: Value) -> OpResult {
        if *caller != Caller::Core {
            return Err(OpError::new(
                "not_permitted",
                "only prefrontal may list live instances",
            ));
        }
        if !params.as_object().is_some_and(|p| p.is_empty()) {
            return Err(invalid_params("flow.instance.live takes an empty object"));
        }
        self.rt.live_instances().map_err(|e| self.core_error(e))
    }

    fn op_events_get(&self, caller: &Caller, params: Value) -> OpResult {
        let invisible = || OpError::new("event_not_visible", "event not visible");
        if *caller != Caller::Core {
            return Err(invisible());
        }
        fn v1() -> u32 {
            1
        }
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Params {
            event_key: String,
            event_name: String,
            #[serde(default = "v1")]
            version: u32,
        }
        let p: Params = serde_json::from_value(params).map_err(invalid_params)?;
        // Claim-check bodies have only a v1 representation. The reader sends an
        // explicit version even for v1; never substitute v1 for another version.
        if p.version != 1 {
            return Err(invisible());
        }
        self.rt
            .claim_check_event_body(&p.event_name, &p.event_key)
            .map_err(|e| self.core_error(e))?
            .ok_or_else(invisible)
    }

    fn op_revoked_install_ids(&self, caller: &Caller, params: Value) -> OpResult {
        const OP: &str = "flow.revoked_install_ids";
        if *caller != Caller::Core {
            return Err(OpError::not_permitted(OP, caller));
        }
        fn page_size() -> u16 {
            200
        }
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Params {
            after: Option<String>,
            #[serde(default = "page_size")]
            limit: u16,
        }
        let p: Params = serde_json::from_value(params).map_err(invalid_params)?;
        self.rt
            .revoked_install_ids(p.after.as_deref(), p.limit)
            .map_err(|e| self.core_error(e))
    }

    fn template_error(&self, error: basal_core::templates::TemplateError) -> OpError {
        match error {
            basal_core::templates::TemplateError::Store(error) => self.core_error(error),
            basal_core::templates::TemplateError::Refused(error)
                if error.code == "secrets_require_flow_install" =>
            {
                OpError::new(
                    error.code,
                    ManifestError::SecretsRequireFlowInstall.to_string(),
                )
                .with_detail((!error.detail.is_null()).then_some(error.detail))
            }
            basal_core::templates::TemplateError::Refused(error) => {
                let message = error.message.unwrap_or_else(|| error.code.to_owned());
                OpError::new(error.code, message)
                    .with_detail((!error.detail.is_null()).then_some(error.detail))
            }
        }
    }

    /// Only the tool's text includes the notes about setup and expiry.
    pub(crate) fn handle_instantiate(
        &self,
        caller: &Caller,
        params: Value,
    ) -> Result<(Value, basal_core::templates::InstanceNotes), OpError> {
        let result = self.op_instantiate(caller, params);
        trace_refusal(caller, "flow.instantiate", &result);
        result
    }

    fn op_instantiate(
        &self,
        caller: &Caller,
        params: Value,
    ) -> Result<(Value, basal_core::templates::InstanceNotes), OpError> {
        if !matches!(
            caller,
            Caller::Operator | Caller::Core | Caller::Agent { .. }
        ) {
            return Err(OpError::not_permitted("flow.instantiate", caller));
        }
        fn empty_object() -> Value {
            json!({})
        }
        fn given_duration<'de, D: serde::Deserializer<'de>>(
            decoder: D,
        ) -> Result<Option<String>, D::Error> {
            // Only a missing key uses the default. A present null is not a duration.
            String::deserialize(decoder)
                .map(Some)
                .map_err(|error| serde::de::Error::custom(format!("expires_in: {error}")))
        }
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Params {
            template: String,
            version: Option<u32>,
            #[serde(default = "empty_object")]
            params: Value,
            #[serde(default, deserialize_with = "given_duration")]
            expires_in: Option<String>,
            #[serde(default)]
            agent_id: Option<String>,
        }
        let p: Params = serde_json::from_value(params).map_err(invalid_params)?;
        let (agent, maker) = match caller {
            Caller::Operator | Caller::Core => (
                p.agent_id
                    .as_deref()
                    .ok_or_else(|| invalid_params("operator must name agent_id"))?,
                if *caller == Caller::Core {
                    InstanceMaker::Module {
                        module: CORE_MODULE,
                    }
                } else {
                    InstanceMaker::Operator
                },
            ),
            Caller::Agent { agent_id, .. } if p.agent_id.is_none() => {
                (agent_id.as_str(), InstanceMaker::Agent { agent_id })
            }
            _ => return Err(OpError::not_permitted("flow.instantiate", caller)),
        };
        self.refuse_waiting(agent)?;
        self.refuse_moving(agent)?;
        let lifetime = match p.expires_in.as_deref() {
            Some(duration) => InstanceLifetimeRequest::Dated(duration),
            None => InstanceLifetimeRequest::Omitted {
                without_end_capability: basal_host::core_host::core_provides(
                    self.flow_transport.as_ref(),
                    basal_host::core_host::FLOW_INSTANCES_WITHOUT_END_V1,
                )
                .ok(),
            },
        };
        self.rt
            .instantiate_selected_with_lifetime(
                &p.template,
                p.version,
                agent,
                &p.params,
                lifetime,
                maker,
            )
            .map_err(|e| self.template_error(e))
    }

    fn op_end_instance(&self, caller: &Caller, params: Value) -> OpResult {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Params {
            flow_id: String,
        }
        let p: Params = serde_json::from_value(params).map_err(invalid_params)?;
        match caller {
            Caller::Operator | Caller::Core => {}
            Caller::Agent { agent_id, .. } if self.owns(agent_id, &p.flow_id)? => {}
            _ => {
                return Err(OpError::new(
                    "not_permitted",
                    "only the owner or operator may end a template instance",
                ));
            }
        }
        if self
            .rt
            .flow(&p.flow_id)
            .map_err(|e| self.core_error(e))?
            .is_none()
        {
            return Err(OpError::new("not_found", format!("no flow {}", p.flow_id)));
        }
        self.refuse_moving_flow(&p.flow_id)?;
        self.rt
            .end_instance(&p.flow_id)
            .map_err(|e| self.template_error(e))
    }

    fn op_package(&self, caller: &Caller, method: &str, params: Value) -> OpResult {
        let reconciler = || match caller {
            Caller::Core => Ok(PackageReconciler::Core),
            Caller::Module { module_id } if PACKAGE_OWNER_MODULES.contains(&module_id.as_str()) => {
                Ok(PackageReconciler::Module(module_id))
            }
            _ => Err(OpError::not_permitted(method, caller)),
        };
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Register {
            script: String,
            manifest: String,
            #[serde(default, deserialize_with = "decode_persona")]
            persona: Option<Persona>,
        }
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Get {
            package: String,
            version: u32,
        }
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Supersede {
            package: String,
            by: String,
        }
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Ensure {
            package: String,
            version: u32,
            agent_id: String,
            generation: i64,
            #[serde(default, deserialize_with = "decode_persona")]
            persona: Option<Persona>,
        }
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Remove {
            package: String,
            agent_id: String,
            generation: i64,
        }
        let result = match method {
            "package.register" => {
                let sent_persona = params.get("persona").is_some();
                let (registrar, p) = (|| {
                    let registrar = if *caller == Caller::Operator {
                        PackageRegistrar::Operator
                    } else {
                        PackageRegistrar::Reconciler(reconciler()?)
                    };
                    if params.get("catalog").is_some() || params.get("catalog_card").is_some() {
                        return Err(OpError::new(
                            "catalog_registration_moved",
                            "catalog flows now come from the install target",
                        ));
                    }
                    let p: Register = serde_json::from_value(params).map_err(invalid_params)?;
                    Ok((registrar, p))
                })()
                .map_err(|error| add_persona_if_sent(error, sent_persona))?;
                let registered = self
                    .rt
                    .register_package_with_persona(
                        registrar,
                        &p.script,
                        &p.manifest,
                        p.persona
                            .as_ref()
                            .map(|persona| PersonaIntake::read(persona, &self.install_settings)),
                    )
                    .map_err(|e| self.package_request_error(e, sent_persona))?;
                self.rt
                    .recheck_moved_flows_after(None, Some(&registered.package));
                let filing = self.file_package_card_inner(
                    &registered.package,
                    registered.version,
                    &registered.code_hash,
                    registered.new,
                    registered.validated_for_card,
                );
                let Some(mut status) = registered.persona else {
                    return filing;
                };
                return match filing {
                    Ok(mut reply) => {
                        if reply["outcome"] == "deferred_persona_off" {
                            status.card = "deferred_persona_off";
                        } else if reply["outcome"] == "card_raised" {
                            // A card is pending for this version. An already-answered
                            // card still travels on the reply as card_id, but the
                            // persona member reads "none" then; the outcome
                            // carries the decision.
                            status.card = "filed";
                        }
                        reply["persona"] = json!(status);
                        Ok(reply)
                    }
                    Err(error) if error.code == "version_revoked" => Err(error),
                    Err(error) => Err(persona_refusal(error, status)),
                };
            }
            "package.supersede" => {
                let registrar = if *caller == Caller::Operator {
                    PackageRegistrar::Operator
                } else {
                    PackageRegistrar::Reconciler(reconciler()?)
                };
                let p: Supersede = serde_json::from_value(params).map_err(invalid_params)?;
                // Let any in-flight card filing record its consent id before
                // supersede closes the card and queues the withdrawal.
                let _filing = basal_proto::util::lock(&self.install_filer.serial);
                self.rt.supersede_package(registrar, &p.package, &p.by)
            }
            "package.get" => {
                if *caller != Caller::Core {
                    return Err(OpError::not_permitted(method, caller));
                }
                let p: Get = serde_json::from_value(params).map_err(invalid_params)?;
                self.rt.get_package(&p.package, p.version)
            }
            "flow.instance.ensure" => {
                if *caller == Caller::Core
                    && (params.get("version").is_none()
                        || params
                            .get("package")
                            .and_then(Value::as_str)
                            .map(|package| {
                                self.rt
                                    .catalog_owns_package(package)
                                    .map_err(|e| self.core_error(e))
                            })
                            .transpose()?
                            .unwrap_or(false))
                {
                    return self.op_catalog_ensure(params);
                }
                let sent_persona = params.get("persona").is_some();
                let (reconciler, p) = (|| {
                    let reconciler = reconciler()?;
                    if params.get("require_covered").is_some() {
                        return Err(self.package_error(PackageError::CatalogCopyRequired));
                    }
                    let p: Ensure = serde_json::from_value(params).map_err(invalid_params)?;
                    self.rt
                        .check_package_instance_owner(reconciler, &p.package)
                        .map_err(|e| self.package_error(e))?;
                    if let Some(persona) = &p.persona {
                        PackageRegistrar::Reconciler(reconciler)
                            .check_persona_source(persona)
                            .map_err(|e| self.package_error(e))?;
                    }
                    self.refuse_waiting(&p.agent_id)?;
                    self.refuse_moving(&p.agent_id)?;
                    Ok((reconciler, p))
                })()
                .map_err(|error| add_persona_if_sent(error, sent_persona))?;
                let ensured = self.rt.ensure_instance_with_persona(
                    reconciler,
                    &p.package,
                    p.version,
                    &p.agent_id,
                    p.generation,
                    p.persona
                        .as_ref()
                        .map(|persona| PersonaIntake::read(persona, &self.install_settings)),
                );
                if ensured.is_ok() {
                    // A moved instance of this package may be approvable now.
                    self.rt.recheck_moved_flows_after(None, Some(&p.package));
                }
                return ensured.map_err(|e| self.package_request_error(e, sent_persona));
            }
            "flow.instance.remove" => {
                let reconciler = reconciler()?;
                let p: Remove = serde_json::from_value(params).map_err(invalid_params)?;
                self.rt
                    .check_package_instance_owner(reconciler, &p.package)
                    .map_err(|e| self.package_error(e))?;
                self.refuse_moving(&p.agent_id)?;
                self.rt
                    .remove_instance_as(reconciler, &p.package, &p.agent_id, p.generation)
            }
            _ => unreachable!(),
        };
        result.map_err(|e| self.package_error(e))
    }

    fn op_catalog_ensure(&self, mut params: Value) -> OpResult {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Params {
            package: String,
            agent_id: String,
            generation: i64,
            #[serde(default)]
            require_covered: bool,
        }
        // Check presence without decoding either field: catalog ensure does
        // not take them, and agent resolution precedes those refusals.
        let (has_version, has_persona) = params.as_object_mut().map_or((false, false), |fields| {
            (
                fields.remove("version").is_some(),
                fields.remove("persona").is_some(),
            )
        });
        let has_require_covered = params.get("require_covered").is_some();
        let p: Params = serde_json::from_value(params).map_err(invalid_params)?;
        self.rt
            .check_package_instance_owner(PackageReconciler::Core, &p.package)
            .map_err(|e| self.package_error(e))?;
        self.refuse_waiting(&p.agent_id)?;
        self.refuse_moving(&p.agent_id)?;
        let reply = self
            .rt
            .ensure_catalog_instance(
                PackageReconciler::Core,
                &p.package,
                &p.agent_id,
                p.generation,
                CatalogEnsureOptions {
                    has_version,
                    has_persona,
                    require_covered: has_require_covered.then_some(p.require_covered),
                },
            )
            .map_err(|e| self.package_error(e))?;
        if reply["state"] == "pending" {
            self.wake_catalog_filer();
        }
        Ok(reply)
    }

    fn op_package_catalog_status(&self, caller: &Caller, params: Value) -> OpResult {
        if *caller != Caller::Core {
            return Err(OpError::not_permitted("package.catalog_status", caller));
        }
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Params {
            package: String,
            version: u32,
            state: CatalogPinState,
            observed_at_ms: i64,
            catalog: Option<Value>,
        }
        if params.get("catalog").is_some_and(|v| !v.is_object()) {
            return Err(invalid_params("catalog must be an object"));
        }
        let p: Params = serde_json::from_value(params).map_err(invalid_params)?;
        if p.package.is_empty() || p.version == 0 {
            return Err(invalid_params("package and positive version are required"));
        }
        if p.state == CatalogPinState::Fresh && p.catalog.is_some() {
            return Err(invalid_params("fresh reports must omit catalog"));
        }
        let applied = self
            .rt
            .report_package_catalog_status(
                &p.package,
                p.version,
                p.state,
                p.observed_at_ms,
                p.catalog.as_ref(),
            )
            .map_err(|e| self.package_error(e))?;
        Ok(json!({"applied": applied}))
    }

    fn package_request_error(&self, error: PackageError, sent_persona: bool) -> OpError {
        let fallback = sent_persona
            && !matches!(
                error,
                PackageError::PersonaRefused { .. } | PackageError::TemplateMoved { .. }
            );
        add_persona_if_sent(self.package_error(error), fallback)
    }

    fn package_error(&self, e: PackageError) -> OpError {
        match e {
            PackageError::Install(e) => self.install_filer.filing_error(InstallKind::Package, e),
            PackageError::Store(e) => self.core_error(e),
            PackageError::InvalidField { field, message } => {
                invalid_params(message).with_detail(Some(json!({"field":field})))
            }
            PackageError::CatalogCopyRequired => OpError::new(
                "invalid_request",
                "require_covered is only accepted for catalog copies",
            )
            .with_detail(Some(json!({"field":"require_covered"}))),
            PackageError::CatalogCopyNotCovered {
                reason,
                package,
                version,
            } => {
                let mut detail = json!({"reason":reason,"package":package});
                if let Some(version) = version {
                    detail["version"] = json!(version);
                }
                OpError::new(
                    "catalog_copy_not_covered",
                    "the catalog install approval does not cover this copy",
                )
                .with_detail(Some(detail))
            }
            PackageError::CatalogFirstUseRefused(code) if code == SECRET_CARD_UNSUPPORTED => {
                secret_card_unsupported(SECRET_CARD_UNSUPPORTED_MESSAGE)
            }
            PackageError::CatalogFirstUseRefused(code) => OpError::new(&code, &code),
            PackageError::TemplateMoved { target } => OpError::new(
                "template_moved",
                format!("the template has moved to {target}"),
            )
            .with_detail(Some(json!({"use":target}))),
            PackageError::OwnedByOtherModule { owner } => OpError::new(
                "package_owned_by_other_module",
                format!("the package is owned by {owner}"),
            )
            .with_detail(Some(json!({"owner": owner}))),
            PackageError::PersonaRefused { refusal, status } => {
                let error = self.package_error(*refusal);
                match status {
                    Some(status) => persona_refusal(error, status),
                    None => error,
                }
            }
            PackageError::Refused { code, current } => OpError::new(
                code,
                current.map_or_else(
                    || code.to_owned(),
                    |current| format!("the call is stale; the current generation is {current}"),
                ),
            )
            .with_detail(
                current
                    .map(|current| json!({"current":current}))
                    .or_else(|| {
                        matches!(
                            code,
                            basal_host::catalog::AGENT_REGISTRY_UNAVAILABLE
                                | "identity_unavailable"
                                | "version_pending"
                                | "version_unregistered"
                                | "persona_catalog_unavailable"
                        )
                        .then(|| json!({"retryable": true}))
                    }),
            ),
        }
    }

    // ---- flow.install --------------------------------------------------

    fn parse_install_manifest(&self, script: &str, text: &str) -> Result<Manifest, OpError> {
        self.rt
            .parse_install_manifest(script, text)
            .map_err(|e| match e {
                InstallError::Manifest(
                    e @ (ManifestError::ParamsRequirePackage { .. }
                    | ManifestError::TriggerKinds { .. }
                    | ManifestError::CombinedTriggerAt
                    | ManifestError::OnCreateRequiresTemplate
                    | ManifestError::InvalidEnds
                    | ManifestError::EndsRequiresTemplate
                    | ManifestError::LlmGrantRemoved
                    | ManifestError::ExplanationRequired
                    | ManifestError::ChangesRequired
                    | ManifestError::ApprovalTextTooLong { .. }
                    | ManifestError::SecretIntake { .. }
                    | ManifestError::Notice { .. }
                    | ManifestError::AudienceSinkNamed
                    | ManifestError::AudienceFactsRequiresGlobal
                    | ManifestError::AudienceFactsPrivateText
                    | ManifestError::AudienceFactsMixedTargets
                    | ManifestError::AudiencePlaceholderWithoutAudience
                    | ManifestError::ForTargetRequiresAudience
                    | ManifestError::RunBoundExceedsAudienceLimit),
                ) => self.install_error(InstallError::Manifest(e)),
                InstallError::Manifest(other) => OpError::new(
                    "install_refused",
                    format!("the manifest is invalid: {other}"),
                ),
                other => self.install_error(other),
            })
    }

    fn install_owner_refusal(caller: &Caller, flow_id: &str) -> OpError {
        if matches!(caller, Caller::Local | Caller::OperatorApp) {
            OpError::operator_attestation_required(&format!(
                "replacing flow {flow_id}, which someone else wrote"
            ))
        } else {
            OpError::new(
                "not_permitted",
                format!("flow {flow_id} belongs to someone else"),
            )
        }
    }

    fn op_install(&self, caller: &Caller, params: Value) -> OpResult {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Params {
            script: String,
            /// The manifest's exact text: the code hash covers its bytes.
            manifest: String,
            #[serde(default)]
            author: Option<String>,
            #[serde(default)]
            loop_override: bool,
        }
        let p: Params = serde_json::from_value(params).map_err(invalid_params)?;
        let manifest = self.parse_install_manifest(&p.script, &p.manifest)?;
        // Package instances derive their ids from the package and agent.
        // Plain installs must not occupy that namespace before an instance exists.
        if manifest.id.rsplit_once('_').is_some_and(|(_, suffix)| {
            suffix.len() == 16
                && suffix
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        }) {
            if matches!(
                caller,
                Caller::Operator | Caller::Local | Caller::OperatorApp | Caller::Agent { .. }
            ) && self
                .rt
                .package_registered(&manifest.id)
                .map_err(|e| self.core_error(e))?
            {
                return Err(self.install_error(InstallError::FlowIdTaken(manifest.id)));
            }
            return Err(OpError::new(
                "flow_id_reserved",
                format!("flow id {} is reserved for package instances", manifest.id),
            ));
        }
        // Authorization: an agent installs for itself, never with the
        // operator's loop override, and only a flow no other agent wrote.
        let author = match caller {
            Caller::Operator => p.author.unwrap_or_else(|| "operator".to_owned()),
            Caller::Agent {
                agent_id: agent, ..
            } => {
                if p.author.as_ref().is_some_and(|a| a != agent) {
                    return Err(OpError::new(
                        "not_permitted",
                        "an agent installs flows for itself only",
                    ));
                }
                if p.loop_override {
                    return Err(OpError::new(
                        "not_permitted",
                        "only the operator may override the loop install rule",
                    ));
                }
                let owners = self.owners(&manifest.id)?;
                if owners.iter().any(|o| o != agent) {
                    return Err(Self::install_owner_refusal(caller, &manifest.id));
                }
                agent.clone()
            }
            // A stamped operator app is a local caller first: it keeps
            // every right a local caller has, and gains only the phone ops.
            Caller::Local | Caller::OperatorApp => {
                if p.author.as_ref().is_some_and(|a| a != LOCAL_AUTHOR) {
                    return Err(OpError::operator_attestation_required(
                        "installing a flow in another author's name",
                    ));
                }
                if p.loop_override {
                    return Err(OpError::operator_attestation_required(
                        "overriding the loop install rule",
                    ));
                }
                let owners = self.owners(&manifest.id)?;
                if owners.iter().any(|o| o != LOCAL_AUTHOR) {
                    return Err(Self::install_owner_refusal(caller, &manifest.id));
                }
                // Local authors are unverified. Their flow must declare
                // where it can deliver digests, either to a named agent or
                // to its declared audience.
                if manifest.digest_sinks().next().is_none() {
                    return Err(OpError::new(
                        "local_install_needs_digest_sink",
                        "a local caller's flow must declare at least one digest sink",
                    ));
                }
                LOCAL_AUTHOR.to_owned()
            }
            Caller::Core | Caller::Module { .. } | Caller::Other(_) => {
                return Err(OpError::not_permitted("flow.install", caller));
            }
        };

        self.refuse_moving(&author)?;
        // Read the display name before the install writes to the store. A
        // registry outage must not prevent an admitted agent from installing.
        let verified_name = if let Caller::Agent { agent_id, .. } = caller {
            self.agent_display_profile(agent_id)
                .and_then(|profile| profile.name)
        } else {
            None
        };
        let card_author = card_author(caller, verified_name.as_deref())?;
        let request = InstallRequest {
            script: p.script,
            manifest: p.manifest,
            author,
            loop_override: p.loop_override,
        };
        let (installed, policy_facts) = if let Some(installer) = caller.installing_head() {
            let policy = basal_core::install_policy::PolicyIntake::read(
                &manifest,
                installer,
                self.install_settings.read(),
                &basal_host::install_settings::EntorhinalWorkspaceAuthority(
                    self.flow_transport.clone(),
                ),
            );
            self.rt.install_with_policy(&request, &policy)
        } else if matches!(caller, Caller::Operator) {
            self.rt
                .install(&request)
                .map(|installed| (installed, Vec::new()))
        } else {
            self.rt
                .install_for_owner(&request)
                .map(|installed| (installed, Vec::new()))
        }
        .map_err(|e| match e {
            InstallError::NotOwner { ref flow_id, .. } => {
                Self::install_owner_refusal(caller, flow_id)
            }
            _ => self.install_error(e),
        })?;

        self.install_card(card_author, &manifest, &request, installed, policy_facts)
    }

    fn install_card(
        &self,
        author: card_render::Author<'_>,
        manifest: &Manifest,
        request: &InstallRequest,
        installed: basal_core::Installed,
        policy_facts: Vec<Value>,
    ) -> OpResult {
        let filer = &self.install_filer;
        // A version that needs no new card needs no names either.
        let names = if matches!(
            self.rt
                .install_filing(InstallKind::Flow, &installed.flow_id, installed.version)
                .map_err(|e| self.install_error(e))?,
            Filing::New | Filing::Send(FilingAttempt { request: None, .. })
        ) {
            filer.recipient_names(&installed.flow_id, installed.version, author.agent_id())?
        } else {
            AgentNames::default()
        };
        let _filing = basal_proto::util::lock(&filer.serial);
        let filing = filer.prepare_flow_filing(
            FlowFilingRequester {
                author,
                origin: FilingOrigin::LocalRequest {
                    author: &request.author,
                },
            },
            manifest,
            request,
            &installed,
            policy_facts,
            &names,
        )?;
        let reply = filer.finish_filing(
            InstallKind::Flow,
            &installed.flow_id,
            installed.version,
            &installed.code_hash,
            installed.new,
            filing,
        );
        if reply.is_err() {
            // The card may have reached Approvals anyway. The filing worker has
            // to know when its statements end, so that it can ask again.
            self.wake_catalog_filer();
        }
        reply
    }

    /// Files or resumes the card of a package version already recorded by registration.
    pub fn file_package_card(
        &self,
        id: &str,
        version: u32,
        hash: &[u8; 32],
        new: bool,
    ) -> OpResult {
        if self.automations_held() {
            return Err(OpError::restore_pending());
        }
        self.file_package_card_inner(id, version, hash, new, false)
    }

    fn file_package_card_inner(
        &self,
        id: &str,
        version: u32,
        hash: &[u8; 32],
        new: bool,
        validated_for_card: bool,
    ) -> OpResult {
        let filer = &self.install_filer;
        let _filing = basal_proto::util::lock(&filer.serial);
        self.rt
            .check_package_not_superseded(id)
            .map_err(|e| self.package_error(e))?;
        let filing = filer.prepare_package_filing(id, version, || {
            if !validated_for_card {
                self.rt
                    .validate_package_for_card(id, version)
                    .map_err(|e| self.package_error(e))?;
            }
            Ok(())
        })?;
        let mut reply =
            filer.finish_filing(InstallKind::Package, id, version, hash, new, filing)?;
        reply
            .as_object_mut()
            .expect("install reply is an object")
            .remove("flow_id");
        reply["package"] = json!(id);
        Ok(reply)
    }

    fn sweep_persona_cards(&self, package: &str, persona_id: &str) -> Result<Vec<Value>, OpError> {
        let versions = self
            .rt
            .pending_persona_versions(package, persona_id)
            .map_err(|e| self.core_error(e))?;
        let mut cards = Vec::new();
        for version in versions {
            let outcome = self
                .sweep_persona_version(package, persona_id, version)
                .unwrap_or_else(|error| Some(PersonaCardOutcome::Failed(error.code)));
            if let Some(outcome) = outcome {
                cards.push(json!({"version":version,"outcome":outcome.code()}));
            }
        }
        Ok(cards)
    }

    fn sweep_persona_version(
        &self,
        package: &str,
        persona_id: &str,
        version: u32,
    ) -> Result<Option<PersonaCardOutcome>, OpError> {
        let filer = &self.install_filer;
        let _filing = basal_proto::util::lock(&filer.serial);
        let pending = || {
            self.rt
                .pending_persona_version_is_stale(package, persona_id, version)
                .map_err(|e| self.core_error(e))
        };
        match pending()? {
            None => return Ok(None),
            Some(true) => return Ok(Some(PersonaCardOutcome::Stale)),
            Some(false) => {}
        }

        let outcome = (|| {
            let filing = filer.prepare_package_filing(package, version, || {
                self.rt
                    .validate_package_for_card(package, version)
                    .map_err(|e| self.package_error(e))
            })?;
            // Preparing a card may have waited on a provider while the package
            // gained a newer approval or the visited version left pending.
            match pending()? {
                None => return Ok(None),
                Some(true) => return Ok(Some(PersonaCardOutcome::Stale)),
                Some(false) => {}
            }
            let (filing, sent_here) = filer.send_filing(filing)?;
            Ok(match filing {
                _ if sent_here => Some(PersonaCardOutcome::Filed),
                Filing::Filed(_) => Some(PersonaCardOutcome::CardRaised),
                Filing::Declined(_) => Some(PersonaCardOutcome::Declined),
                Filing::DeferredPersonaOff { .. } => Some(PersonaCardOutcome::DeferredPersonaOff),
                Filing::Approved { .. } => None,
                Filing::New | Filing::Idle | Filing::Send(_) => {
                    return Err(consent_unavailable(
                        "the install attempt changed before filing completed",
                    ));
                }
            })
        })();
        if pending()?.is_none() {
            return Ok(None);
        }
        outcome
    }
}

impl InstallFiler {
    fn begin_filing(
        &self,
        kind: InstallKind,
        id: &str,
        version: u32,
        provider: &str,
        fields: &Value,
        origin: FilingOrigin<'_>,
    ) -> Result<Filing, OpError> {
        self.rt
            .begin_install_filing(kind, id, version, provider, fields, origin)
            .map_err(|e| self.filing_error(kind, e))
    }

    fn prepare_flow_filing(
        &self,
        requester: FlowFilingRequester<'_>,
        manifest: &Manifest,
        request: &InstallRequest,
        installed: &basal_core::Installed,
        policy_facts: Vec<Value>,
        names: &AgentNames,
    ) -> Result<Filing, OpError> {
        let FlowFilingRequester { author, origin } = requester;
        let id = &installed.flow_id;
        let version = installed.version;
        let kind = InstallKind::Flow;
        let mut filing = match origin {
            FilingOrigin::LocalRequest { author } => {
                self.rt.local_flow_install_filing(id, version, author)
            }
            _ => self.rt.install_filing(kind, id, version),
        }
        .map_err(|e| self.install_error(e))?;
        // Only a renewal that Basal has reserved is returned without its request.
        let mut renewal = matches!(&filing, Filing::Send(attempt) if attempt.request.is_none());
        if matches!(filing, Filing::New) {
            self.check_may_send(kind, id, version)?;
            let (provider, mut catalog) =
                self.consent.install_catalog().map_err(consent_refusal)?;
            card_render::add_dynamic_tools(&mut catalog, &request.manifest, self.catalog.as_ref());
            let dry_run = self
                .dry
                .run_install(
                    request,
                    Mode::Capture,
                    &DryTrigger::Schedule { window: None },
                    self.rt.config().clock.now_ms(),
                )
                .unwrap_or_else(|e| json!({"error": e.to_string()}));
            let fields =
                self.flow_card_fields(author, manifest, request, installed, policy_facts, dry_run);
            filing = self.begin_filing(kind, id, version, &provider, &fields, origin)?;
            if let Filing::Send(attempt) = &filing {
                // The old card can have ended during the trial run.
                renewal = attempt.request.is_none()
                    && self
                        .rt
                        .flow_card_is_renewal(attempt)
                        .map_err(|e| self.core_error(e))?;
            }
            if let Filing::Send(attempt) = &filing
                && attempt.request.is_none()
                && !renewal
            {
                let prepared = self.prepare_flow_card(author, manifest, attempt, &catalog, names);
                let (params, statements) = match prepared {
                    Ok(prepared) => prepared,
                    Err(error) => {
                        self.abandon_flow_preparation(attempt)?;
                        return Err(error);
                    }
                };
                if !self
                    .rt
                    .store_install_request(attempt, &params, &statements)
                    .map_err(|e| self.core_error(e))?
                {
                    self.abandon_flow_preparation(attempt)?;
                }
            }
        }
        if renewal && let Filing::Send(attempt) = &filing {
            filing = Filing::Send(
                self.prepare_flow_renewal(attempt, names)
                    .map_err(|failure| failure.error)?,
            );
        }
        Ok(filing)
    }

    fn flow_card_fields(
        &self,
        author: card_render::Author<'_>,
        manifest: &Manifest,
        request: &InstallRequest,
        installed: &basal_core::Installed,
        policy_facts: Vec<Value>,
        dry_run: Value,
    ) -> Value {
        let mut fields = card::fields(&CardInput {
            manifest,
            script: &request.script,
            manifest_text: &request.manifest,
            author: &request.author,
            installed,
            catalog: self.catalog.as_ref(),
            dry_run,
        });
        fields["wire_author"] = author.wire();
        if !policy_facts.is_empty() {
            fields["policy_facts"] = json!(policy_facts);
        }
        fields
    }

    #[cfg(test)]
    pub(crate) fn resume_restored(&self, flow: &str) -> Result<Option<Filing>, OpError> {
        let Some(target) = self
            .rt
            .restored_resume_target(flow)
            .map_err(|e| self.install_error(e))?
        else {
            return Ok(None);
        };
        let names = match self
            .rt
            .restored_resume_preflight(&target)
            .map_err(|e| self.install_error(e))?
        {
            Filing::New => {
                self.recipient_names(flow, target.version(), Some(&target.request().author))?
            }
            _ => AgentNames::default(),
        };
        let _serial = basal_proto::util::lock(&self.serial);
        let filing = match self
            .rt
            .restored_resume_preflight(&target)
            .map_err(|e| self.install_error(e))?
        {
            Filing::New => self.prepare_restored_resume(&target, &names)?,
            other => other,
        };
        let Filing::Send(attempt) = &filing else {
            return Ok(Some(filing));
        };
        self.send_install_attempt(attempt)?;
        self.rt
            .recover_install_filing(InstallKind::Flow, flow, target.version())
            .map(Some)
            .map_err(|e| self.install_error(e))
    }

    #[cfg(test)]
    fn prepare_restored_resume(
        &self,
        target: &basal_core::restore_at_rest::RestoredResumeTarget,
        names: &AgentNames,
    ) -> Result<Filing, OpError> {
        let validated = self
            .rt
            .validate_restored_resume(target)
            .map_err(|e| self.install_error(e))?;
        let request = target.request();
        let manifest = validated.manifest();
        let agent_name;
        let author = match request.author.as_str() {
            basal_core::decisions::OPERATOR_ACTOR => card_render::Author::Operator,
            author if author.starts_with("local:") => card_render::Author::Local,
            agent_id => {
                agent_name = self.agent_name(agent_id)?;
                card_render::Author::Restored {
                    agent_id,
                    name: &agent_name,
                }
            }
        };
        let (provider, mut catalog) = self.consent.install_catalog().map_err(consent_refusal)?;
        card_render::add_dynamic_tools(&mut catalog, &request.manifest, self.catalog.as_ref());
        let dry_run = self
            .dry
            .run_stored(&DryRunRequest {
                script: request.script.clone(),
                manifest: request.manifest.clone(),
                author: request.author.clone(),
                loop_override: request.loop_override,
                mode: Mode::Capture,
                trigger: DryTrigger::Schedule { window: None },
                now_ms: self.rt.config().clock.now_ms(),
            })
            .unwrap_or_else(|e| json!({"error":e.to_string()}));
        let fields = self.flow_card_fields(author, manifest, request, &validated.installed(), vec![json!({
            "label":"Why you're asked",
            "value":"This automation came from another computer. Approve it before it can run here."
        })], dry_run);
        let filing = self.begin_filing(
            InstallKind::Flow,
            target.flow_id(),
            target.version(),
            &provider,
            &fields,
            FilingOrigin::RestoredResume(&validated),
        )?;
        let Filing::Send(attempt) = &filing else {
            return Ok(filing);
        };
        let stored = match self.card_versions(InstallKind::Flow, target.flow_id(), target.version())
        {
            Ok(stored) => stored,
            Err(error) => {
                self.abandon_flow_preparation(attempt)?;
                return Err(error);
            }
        };
        if stored.manifest != request.manifest || stored.script != request.script {
            self.abandon_flow_preparation(attempt)?;
            return Ok(Filing::Idle);
        }
        let (params, statements) = match self
            .prepare_flow_card_from_versions(author, manifest, attempt, &catalog, names, &stored)
        {
            Ok(prepared) => prepared,
            Err(error) => {
                self.abandon_flow_preparation(attempt)?;
                return Err(error);
            }
        };
        if !self
            .rt
            .store_install_request(attempt, &params, &statements)
            .map_err(|e| self.core_error(e))?
        {
            self.abandon_flow_preparation(attempt)?;
            return Ok(Filing::Idle);
        }
        Ok(filing)
    }

    /// Prepares the card of a renewal that Basal has reserved, from the texts
    /// that the install stored. If the vault or Approvals can't be asked now, the
    /// reservation stays and the filing worker tries again. After the vault was
    /// asked, only its permanent answer about the key ends the renewal.
    fn prepare_flow_renewal(
        &self,
        attempt: &FilingAttempt,
        names: &AgentNames,
    ) -> Result<FilingAttempt, SendFailure> {
        let card = &attempt.card;
        let fields: Value = serde_json::from_str(&card.card)
            .map_err(|e| self.core_error(CoreError::Corrupt(e.to_string())))?;
        let wire = &fields["wire_author"];
        let name;
        let author = if wire["operator"] == true {
            card_render::Author::Operator
        } else if wire["local"] == true {
            card_render::Author::Local
        } else if let Some(reference) = wire["scope"].as_str() {
            name = self.agent_name(&card.author)?;
            card_render::Author::Scope {
                reference,
                agent_id: &card.author,
                verified_name: &name,
            }
        } else if wire["agent_id"].is_string() {
            // Basal itself asked for this one, after the flow came with a move.
            name = self.agent_name(&card.author)?;
            card_render::Author::Moved {
                agent_id: &card.author,
                name: &name,
            }
        } else {
            let code = "card_author_missing";
            self.rt
                .end_flow_card_renewal(attempt, code)
                .map_err(|e| self.core_error(e))?;
            return Err(OpError::new(code, "the stored install card names no author").into());
        };
        let (provider, mut catalog) = self.consent.install_catalog().map_err(consent_refusal)?;
        let stored = self.card_versions(attempt.kind, &card.flow_id, card.version)?;
        card_render::add_dynamic_tools(&mut catalog, &stored.manifest, self.catalog.as_ref());
        let manifest = Manifest::parse_stored(&stored.manifest)
            .map_err(|e| self.core_error(CoreError::Corrupt(e.to_string())))?;
        let Some(claimed) = self
            .rt
            .claim_flow_card_renewal(attempt, &provider)
            .map_err(|e| self.core_error(e))?
        else {
            return Ok(attempt.clone());
        };
        let mut statements = Vec::new();
        if let Err(error) = self.prepare_statements(&claimed, &stored, &mut statements) {
            match vault_failure(&error) {
                VaultFailure::Final(code) if !may_pass(code) => {
                    self.rt.end_flow_card_renewal(&claimed, code)
                }
                VaultFailure::NothingPrepared => self
                    .rt
                    .retry_flow_card_renewal(&claimed, !statements.is_empty()),
                VaultFailure::Final(_) | VaultFailure::Unclear => {
                    self.rt.retry_flow_card_renewal(&claimed, true)
                }
            }
            .map_err(|e| self.core_error(e))?;
            return Err(SendFailure::at_vault(consent_refusal(error)));
        }
        let params = match self.render_flow_card(
            &stored.render(&claimed, &catalog),
            author,
            &manifest,
            &claimed,
            &statements,
            CardNames::Flow(names),
        ) {
            Ok(params) => params,
            Err(error) => {
                if error.code == SECRET_CARD_SPANS_VAULTS {
                    self.rt.end_flow_card_renewal(&claimed, &error.code)
                } else {
                    self.rt.retry_flow_card_renewal(&claimed, true)
                }
                .map_err(|e| self.core_error(e))?;
                return Err(SendFailure::at_vault(error));
            }
        };
        if !self
            .rt
            .store_install_request(&claimed, &params, &statements)
            .map_err(|e| self.core_error(e))?
        {
            self.abandon_flow_preparation(&claimed)?;
        }
        Ok(claimed)
    }

    /// The name of an agent for a card that Basal files by itself. The agent's
    /// id stands in for a missing name. If the registry can't be read, the card
    /// is tried again later.
    fn agent_name(&self, agent: &str) -> Result<String, OpError> {
        Ok(self
            .catalog
            .agent_profile(agent)
            .map_err(|error| agent_registry_unavailable(&error))?
            .and_then(|profile| profile.name)
            .filter(|name| !name.is_empty())
            .unwrap_or_else(|| agent.to_owned()))
    }

    /// Names for the agents other than the `author` that a card for this version
    /// shows by id, including those of the approved version it is compared with.
    /// Call this before taking the `serial` lock, because it can wait for the
    /// agent registry. All names come from one read of the registry. If that read
    /// fails, there are no names and the card shows ids.
    pub(crate) fn recipient_names(
        &self,
        flow_id: &str,
        version: u32,
        author: Option<&str>,
    ) -> Result<AgentNames, OpError> {
        let manifests = self
            .rt
            .store()
            .read(|conn| {
                let mut statement = conn.prepare_cached(
                    "SELECT manifest FROM installs WHERE flow_id=?1 AND (version=?2 OR version=(
                        SELECT MAX(version) FROM installs WHERE flow_id=?1 AND version<?2
                        AND state='approved' AND revoked_at IS NULL))",
                )?;
                let rows = statement
                    .query_map(rusqlite::params![flow_id, version], |r| {
                        r.get::<_, String>(0)
                    })?
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(rows)
            })
            .map_err(|e| self.core_error(e))?;
        let mut ids = BTreeSet::new();
        for manifest in &manifests {
            card_render::collect_agent_ids(manifest, &mut ids);
        }
        if let Some(author) = author {
            ids.remove(author);
        }
        if ids.is_empty() {
            return Ok(AgentNames::default());
        }
        Ok(match self.catalog.agent_directory() {
            Some(directory) => AgentNames::new(directory.into_names().unwrap_or_default()),
            // A catalog without a directory answers from memory.
            None => AgentNames::new(ids.into_iter().filter_map(|id| {
                let profile = self.catalog.agent_profile(&id).ok().flatten()?;
                Some((id, profile.name))
            })),
        })
    }

    fn abandon_flow_preparation(&self, attempt: &FilingAttempt) -> Result<(), OpError> {
        self.rt
            .abandon_prepared_secret_install(
                &attempt.card.flow_id,
                attempt.card.version,
                &attempt.install_id,
            )
            .map_err(|e| self.core_error(e))?;
        self.rt
            .drain_secret_revocations()
            .map_err(|e| self.core_error(e))
    }

    fn prepare_flow_card(
        &self,
        author: card_render::Author<'_>,
        manifest: &Manifest,
        attempt: &FilingAttempt,
        catalog: &[Value],
        names: &AgentNames,
    ) -> Result<(Value, Vec<PreparedStatement>), OpError> {
        let card = &attempt.card;
        let stored = self.card_versions(attempt.kind, &card.flow_id, card.version)?;
        self.prepare_flow_card_from_versions(author, manifest, attempt, catalog, names, &stored)
    }

    fn prepare_flow_card_from_versions(
        &self,
        author: card_render::Author<'_>,
        manifest: &Manifest,
        attempt: &FilingAttempt,
        catalog: &[Value],
        names: &AgentNames,
        stored: &CardVersions,
    ) -> Result<(Value, Vec<PreparedStatement>), OpError> {
        let mut statements = Vec::new();
        self.prepare_statements(attempt, stored, &mut statements)
            .map_err(consent_refusal)?;
        let request = self.render_flow_card(
            &stored.render(attempt, catalog),
            author,
            manifest,
            attempt,
            &statements,
            CardNames::Flow(names),
        )?;
        Ok((request, statements))
    }

    fn prepare_statements(
        &self,
        attempt: &FilingAttempt,
        stored: &CardVersions,
        statements: &mut Vec<PreparedStatement>,
    ) -> Result<(), ConsentError> {
        let card = &attempt.card;
        let flow = json!({"flow_id":card.flow_id,"version":card.version,"code_hash":code_hash_hex(&card.code_hash),"install_id":attempt.install_id});
        let raw: Value = serde_json::from_str(&stored.manifest)
            .map_err(|e| ConsentError::Unavailable(e.to_string()))?;
        for secret in raw["secrets"].as_array().into_iter().flatten() {
            let connect_ref = stored
                .connect_ref
                .as_deref()
                .filter(|_| secret["provider"].is_string());
            let statement = self
                .consent
                .prepare_install_statement(&flow, secret, connect_ref)?;
            if statements
                .iter()
                .any(|s| s.request_id == statement.request_id)
            {
                return Err(ConsentError::Secret {
                    code: "secret_statement_mismatch".into(),
                    retryable: false,
                    vault_message: None,
                    vault_detail: None,
                });
            }
            statements.push(statement);
        }
        Ok(())
    }

    fn render_flow_card(
        &self,
        input: &card_render::CardInput<'_>,
        author: card_render::Author<'_>,
        manifest: &Manifest,
        attempt: &FilingAttempt,
        statements: &[PreparedStatement],
        names: CardNames<'_>,
    ) -> OpResult {
        use base64::Engine as _;
        let members = statements
            .iter()
            .map(|statement| {
                // A grant names no vault member: its holder already names this
                // computer, which the filer checked.
                let Some(statement_b64url) = statement.statement_b64url() else {
                    return Ok(None);
                };
                let member = URL_SAFE_NO_PAD
                    .decode(statement_b64url)
                    .ok()
                    .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
                    .and_then(|value| {
                        value["member_id"]
                            .as_str()
                            .filter(|id| !id.is_empty())
                            .map(str::to_owned)
                    });
                if member.is_none() && statement.requires_entry_card {
                    return Err(consent_unavailable(
                        "vault returned an unreadable flow statement",
                    ));
                }
                Ok(member)
            })
            .collect::<Result<Vec<_>, _>>()?
            .into_iter()
            .flatten()
            .collect::<BTreeSet<_>>();
        if members.len() > 1 {
            return Err(OpError::new(
                SECRET_CARD_SPANS_VAULTS,
                format!("this flow's keys live in two vaults ({}); keep its keys on one computer's vault, or split it into two flows", members.into_iter().collect::<Vec<_>>().join(", ")),
            ).with_detail(Some(json!({"retryable":false}))));
        }
        if statements
            .iter()
            .any(|statement| statement.requires_fleet_statement_card)
            && !self
                .consent
                .supports_fleet_statement_cards(&attempt.provider)
        {
            return Err(secret_card_unsupported(
                FLEET_STATEMENT_CARD_UNSUPPORTED_MESSAGE,
            ));
        }
        let has_grants = statements.iter().any(PreparedStatement::is_grant);
        let has_statements = statements.iter().any(|statement| !statement.is_grant());
        // Approvals shows a card mixing grants and statements only to devices
        // that can read both, so such a card needs entry-statement support too.
        if (statements
            .iter()
            .any(|statement| statement.requires_entry_card)
            || (has_grants && has_statements))
            && !self
                .consent
                .supports_entry_statement_cards(&attempt.provider)
        {
            return Err(secret_card_unsupported(SECRET_CARD_UNSUPPORTED_MESSAGE));
        }
        if has_grants && !self.consent.supports_flow_install_grants(&attempt.provider) {
            return Err(secret_card_unsupported(SECRET_CARD_UNSUPPORTED_MESSAGE));
        }
        let fields: Value = serde_json::from_str(&attempt.card.card)
            .map_err(|e| self.core_error(CoreError::Corrupt(e.to_string())))?;
        let secrets: Vec<_> = statements
            .iter()
            .map(|s| card_render::SecretStatement {
                request_id: &s.request_id,
                carried: &s.carried,
            })
            .collect();
        let (audience_name, workspace_name_error) = match &manifest.audience {
            Some(basal_core::manifest::Audience::Workspace { id }) => {
                match self.catalog.workspace_name(id) {
                    Ok(name) => (name, None),
                    Err(_) => (None, Some("workspace display name unavailable")),
                }
            }
            _ => (None, None),
        };
        let warnings = json!(
            fields["warnings"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|warning| json!({"code": warning["kind"], "detail": warning["text"]}))
                .collect::<Vec<_>>()
        );
        let dry_run_text = basal_core::dry_run_text::render(manifest, &fields["dry_run_summary"]);
        let no_names = AgentNames::default();
        let details = card_render::FlowDetails {
            author,
            agent_names: match names {
                CardNames::Flow(names) => names,
                CardNames::Copy(_) => &no_names,
            },
            removed_before: attempt.kind == InstallKind::Flow
                && self.removed_by_operator(&attempt.card.flow_id)?,
            came_along: attempt.kind == InstallKind::Flow
                && self
                    .rt
                    .store()
                    .read(|conn| {
                        basal_core::agent_move::waiting::came_along(
                            conn,
                            &attempt.card.flow_id,
                            attempt.card.version,
                        )
                    })
                    .map_err(|e| self.core_error(e))?,
            session_ref: None,
            audience_name: audience_name.as_deref(),
            workspace_name_error,
            room_titles: &[],
            deferred_digest_agents: &[],
            warnings: &warnings,
            dry_run_summary: &fields["dry_run_summary"],
            dry_run_text: Some(&dry_run_text),
            secrets: &secrets,
        };
        let mut params = match names {
            CardNames::Copy(name) => {
                card_render::catalog_copy(input, &details, &attempt.card.flow_id, name)
            }
            CardNames::Flow(_) => card_render::flow(input, &details),
        }
        .map_err(|e| OpError::new(e.code, e.message))?;
        // The vault's batch approval is already the person's check for a card
        // with statements, so the Cingulate approval must not prompt again.
        if statements.is_empty() && self.consent.supports_card_presence(&attempt.provider) {
            params["require_presence"] = json!(true);
        }
        if let (Some(facts), Some(policy_facts)) = (
            params["facts"].as_array_mut(),
            fields["policy_facts"].as_array(),
        ) {
            facts.extend_from_slice(policy_facts);
        }
        Ok(params)
    }

    /// The cards that the filing worker sends by itself. A card that may already
    /// be with its provider is left out until the provider's answers have been
    /// read; the worker is woken then.
    pub(crate) fn cards_to_send(
        &self,
    ) -> basal_core::Result<Vec<(InstallKind, String, u32, String)>> {
        let mut cards = self.rt.restored_cards_to_send()?;
        cards.extend(
            self.rt
                .flow_card_renewals_to_file()?
                .into_iter()
                .map(|(id, version, card)| (InstallKind::Flow, id, version, card)),
        );
        cards.extend(
            self.rt
                .catalog_cards_to_file()?
                .into_iter()
                .map(|(id, version, card)| (InstallKind::CatalogCopy, id, version, card)),
        );
        let mut ready = Vec::with_capacity(cards.len());
        for (kind, id, version, card) in cards {
            if self.may_send(kind, &id, version)? {
                ready.push((kind, id, version, card));
            }
        }
        Ok(ready)
    }

    pub(crate) fn answers_read(&self, provider: &str) -> bool {
        self.consent
            .answers_read(&basal_host::DecisionPath::Consent(provider.into()))
    }

    /// Whether the open card of this version can be sent, or replaced by a new
    /// one. If it may already be with its provider, the person may have answered
    /// it, and that answer has to be read first (see
    /// [`basal_host::Consent::answers_read`]).
    fn may_send(&self, kind: InstallKind, id: &str, version: u32) -> basal_core::Result<bool> {
        Ok(self
            .rt
            .provider_with_unconfirmed_card(kind, id, version)?
            .is_none_or(|provider| self.answers_read(&provider)))
    }

    fn check_may_send(&self, kind: InstallKind, id: &str, version: u32) -> Result<(), OpError> {
        if self
            .may_send(kind, id, version)
            .map_err(|e| self.core_error(e))?
        {
            return Ok(());
        }
        Err(consent_unavailable(
            "Cingulate may already have the install card, and its answers have not been read yet",
        ))
    }

    pub(crate) fn send_card(
        &self,
        kind: InstallKind,
        id: &str,
        version: u32,
        card_id: &str,
    ) -> Result<(), SendFailure> {
        if kind == InstallKind::CatalogCopy {
            return self.file_catalog_copy(id, version, card_id);
        }
        if let Some(identity) = card_id.strip_prefix("resume:") {
            let _serial = basal_proto::util::lock(&self.serial);
            if let Filing::Send(attempt) = self
                .rt
                .recover_install_filing(kind, id, version)
                .map_err(|e| self.filing_error(kind, e))?
                && attempt.request.is_some()
                && attempt.install_id == identity
            {
                self.send_install_attempt(&attempt)?;
            }
            return Ok(());
        }
        // Only a renewal is rendered here, and the names it shows are read before
        // the lock is taken.
        let names = match self.rt.install_filing(kind, id, version) {
            Ok(Filing::Send(attempt)) if kind == InstallKind::Flow && attempt.request.is_none() => {
                self.recipient_names(id, version, writing_agent(&attempt.card))?
            }
            _ => AgentNames::default(),
        };
        let _serial = basal_proto::util::lock(&self.serial);
        match self.rt.install_filing(kind, id, version) {
            // Only the stored request goes out again. An install does the rest.
            Ok(Filing::Send(attempt)) if attempt.request.is_some() => {
                self.send_install_attempt(&attempt)?;
                Ok(())
            }
            // An automation's card without a request is a reserved renewal.
            Ok(Filing::Send(attempt)) if kind == InstallKind::Flow => {
                let attempt = self.prepare_flow_renewal(&attempt, &names)?;
                self.send_filing(Filing::Send(attempt))?;
                Ok(())
            }
            Err(error @ InstallError::Store(_)) => Err(self.filing_error(kind, error).into()),
            // The version was approved, replaced or revoked by now.
            Ok(_) | Err(_) => Ok(()),
        }
    }

    pub(crate) fn file_catalog_copy(
        &self,
        id: &str,
        version: u32,
        card_id: &str,
    ) -> Result<(), SendFailure> {
        let kind = InstallKind::CatalogCopy;
        let _serial = basal_proto::util::lock(&self.serial);
        let mut filing = self
            .rt
            .install_filing(kind, id, version)
            .map_err(|e| self.filing_error(kind, e))?;
        if !matches!(&filing, Filing::Send(attempt) if attempt.card.card_id == card_id) {
            return Ok(());
        }
        if let Filing::Send(attempt) = &filing
            && attempt.request.is_none()
        {
            let name = self.agent_name(&attempt.card.author)?;
            let (provider, mut catalog) =
                self.consent.install_catalog().map_err(consent_refusal)?;
            let stored = self.card_versions(kind, id, version)?;
            card_render::add_dynamic_tools(&mut catalog, &stored.manifest, self.catalog.as_ref());
            let manifest = Manifest::parse_stored(&stored.manifest)
                .map_err(|e| self.core_error(CoreError::Corrupt(e.to_string())))?;
            filing = self.begin_filing(
                kind,
                id,
                version,
                &provider,
                &Value::Null,
                FilingOrigin::Basal,
            )?;
            let Filing::Send(attempt) = &filing else {
                return Ok(());
            };
            if attempt.card.card_id != card_id {
                return Ok(());
            }
            if attempt.request.is_none() {
                let blocked = if manifest.has_provider_secrets() && stored.connect_ref.is_none() {
                    Some((
                        "connect_ref_required",
                        "provider secrets need a vault Connect reference",
                    ))
                } else if manifest.params.is_some()
                    && !basal_core::templates::ensure_template_eligible(&manifest)
                {
                    Some((
                        "package_has_params",
                        "catalog copies do not supply template parameters",
                    ))
                } else {
                    None
                };
                if let Some((code, message)) = blocked {
                    self.rt
                        .fail_catalog_preparation(attempt, code, true, false, false)
                        .map_err(|e| self.core_error(e))?;
                    return Err(OpError::new(code, message).into());
                }
                let growth = self
                    .rt
                    .catalog_copy_update_growth(card_id)
                    .map_err(|e| self.core_error(e))?;
                let mut statements = Vec::new();
                if manifest
                    .secrets
                    .as_ref()
                    .is_some_and(|secrets| !secrets.is_empty())
                {
                    if !self
                        .rt
                        .mark_catalog_statements_requested(attempt)
                        .map_err(|e| self.core_error(e))?
                    {
                        return Ok(());
                    }
                    if let Err(error) = self.prepare_statements(attempt, &stored, &mut statements) {
                        match vault_failure(&error) {
                            VaultFailure::Final(code) => self.rt.fail_catalog_preparation(
                                attempt,
                                code,
                                true,
                                false,
                                !statements.is_empty() || code == "secret_statement_mismatch",
                            ),
                            VaultFailure::NothingPrepared => self.rt.fail_catalog_preparation(
                                attempt,
                                "vault_unavailable",
                                false,
                                true,
                                !statements.is_empty(),
                            ),
                            VaultFailure::Unclear => {
                                self.rt.note_uncertain_catalog_preparation(attempt)
                            }
                        }
                        .map_err(|e| self.core_error(e))?;
                        return Err(SendFailure::at_vault(consent_refusal(error)));
                    }
                }
                let params = self.render_flow_card(
                    &stored.render(attempt, &catalog),
                    card_render::Author::Operator,
                    &manifest,
                    attempt,
                    &statements,
                    CardNames::Copy(&name),
                );
                let mut params = match params {
                    Ok(params) => params,
                    Err(error) => {
                        self.rt
                            .fail_catalog_preparation(
                                attempt,
                                &error.code,
                                matches!(
                                    error.code.as_str(),
                                    SECRET_CARD_UNSUPPORTED | SECRET_CARD_SPANS_VAULTS
                                ),
                                false,
                                !statements.is_empty(),
                            )
                            .map_err(|e| self.core_error(e))?;
                        return Err(error.into());
                    }
                };
                if let (Some(growth), Some(facts)) = (growth, params["facts"].as_array_mut()) {
                    facts.extend(growth.iter().map(|change| {
                        card_render::growth_fact(&change.kind, &change.item, &catalog)
                    }));
                }
                if !self
                    .rt
                    .store_install_request(attempt, &params, &statements)
                    .map_err(|e| self.core_error(e))?
                    && !statements.is_empty()
                {
                    self.rt
                        .discard_catalog_statements(attempt)
                        .map_err(|e| self.core_error(e))?;
                }
            }
        }
        self.send_filing(filing)?;
        Ok(())
    }

    fn prepare_package_filing(
        &self,
        id: &str,
        version: u32,
        validate_new: impl FnOnce() -> Result<(), OpError>,
    ) -> Result<Filing, OpError> {
        let kind = InstallKind::Package;
        let mut filing = self
            .rt
            .install_filing(kind, id, version)
            .map_err(|e| self.filing_error(kind, e))?;
        let new = matches!(filing, Filing::New);
        if new || matches!(&filing, Filing::Send(attempt) if attempt.request.is_none()) {
            if new {
                // A card that looked open during registration may have settled
                // before filing. Validate before replacing it, not before a resend.
                validate_new()?;
            }
            let (provider, mut catalog) =
                self.consent.install_catalog().map_err(consent_refusal)?;
            let stored = self.card_versions(kind, id, version)?;
            card_render::add_dynamic_tools(&mut catalog, &stored.manifest, self.catalog.as_ref());
            if new {
                filing = self.begin_filing(
                    kind,
                    id,
                    version,
                    &provider,
                    &Value::Null,
                    FilingOrigin::Basal,
                )?;
            }
            if let Filing::Send(attempt) = &filing
                && attempt.request.is_none()
            {
                if attempt.provider != provider {
                    return Err(consent_unavailable(
                        "the consent provider changed before filing",
                    ));
                }
                let mut params = card_render::package(&stored.render(attempt, &catalog))
                    .map_err(|error| OpError::new(error.code, error.message))?;
                if self.consent.supports_card_presence(&attempt.provider) {
                    params["require_presence"] = json!(true);
                }
                self.rt
                    .store_install_request(attempt, &params, &[])
                    .map_err(|e| self.core_error(e))?;
            }
        }
        Ok(filing)
    }

    fn filing_error(&self, kind: InstallKind, error: InstallError) -> OpError {
        if kind == InstallKind::Package && matches!(error, InstallError::Revoked { .. }) {
            return OpError::new("version_revoked", error.to_string());
        }
        self.install_error(error)
    }

    fn removed_by_operator(&self, flow_id: &str) -> Result<bool, OpError> {
        self.rt
            .store()
            .read(|conn| basal_core::install::uninstalled(conn, flow_id))
            .map_err(|e| self.core_error(e))
    }

    fn card_versions(
        &self,
        kind: InstallKind,
        id: &str,
        version: u32,
    ) -> Result<CardVersions, OpError> {
        self.rt.store().read(|conn| {
            let (current, prior, earlier) = match kind {
                InstallKind::Flow => (
                    "SELECT manifest,script,NULL FROM installs WHERE flow_id=?1 AND version=?2",
                    "SELECT manifest,script FROM installs WHERE flow_id=?1 AND version<?2 AND state='approved' AND revoked_at IS NULL ORDER BY version DESC LIMIT 1",
                    card_render::earlier_flow_version(conn, id, version)?,
                ),
                InstallKind::Package => (
                    "SELECT manifest,script,NULL FROM package_versions WHERE package=?1 AND version=?2",
                    "SELECT manifest,script FROM package_versions JOIN package_approvals USING(package,version) WHERE package=?1 AND version<?2 AND state='approved' ORDER BY version DESC LIMIT 1",
                    card_render::earlier_package_version(conn, id, version)?,
                ),
                InstallKind::CatalogCopy => (
                    "SELECT i.manifest,i.script,
                        CASE WHEN json_type(i.connect_refs) IS 'text' THEN NULLIF(json_extract(i.connect_refs,'$'),'') END
                     FROM catalog_installs i JOIN catalog_copies c USING(package) WHERE c.flow_id=?1 AND i.version=?2",
                    "SELECT i.manifest,i.script FROM checked_catalog_installs i JOIN catalog_copies c USING(package) WHERE c.flow_id=?1 AND i.version=c.version AND i.version<>?2",
                    false,
                ),
            };
            let (manifest, script, connect_ref) = conn.query_row(current, rusqlite::params![id,version], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
            let approved = conn.query_row(prior, rusqlite::params![id,version], |r| Ok((r.get(0)?,r.get(1)?))).optional()?;
            Ok(CardVersions { manifest, script, connect_ref, earlier, approved })
        }).map_err(|e| self.core_error(e))
    }

    fn send_filing(&self, mut filing: Filing) -> Result<(Filing, bool), OpError> {
        let mut sent_here = false;
        if let Filing::Send(attempt) = &filing {
            sent_here = self.send_install_attempt(attempt)?;
            filing = self
                .rt
                .install_filing(attempt.kind, &attempt.card.flow_id, attempt.card.version)
                .map_err(|e| self.filing_error(attempt.kind, e))?;
        }
        Ok((filing, sent_here))
    }

    fn send_install_attempt(&self, attempt: &FilingAttempt) -> Result<bool, OpError> {
        let kind = attempt.kind;
        let id = &attempt.card.flow_id;
        let version = attempt.card.version;
        self.check_may_send(kind, id, version)?;
        let request = self
            .rt
            .mark_install_sending(attempt)
            .map_err(|e| self.core_error(e))?;
        if let Some(request) = request {
            let local_card = InstallCard {
                card_id: attempt.card.card_id.clone(),
                flow_id: id.into(),
                version,
                fields: serde_json::from_str(&attempt.card.card)
                    .map_err(|error| self.core_error(CoreError::Corrupt(error.to_string())))?,
            };
            let sent = self
                .consent
                .file_install(&attempt.provider, &request, &local_card);
            let ended = self
                .rt
                .finish_install_send(attempt, &sent)
                .map_err(|e| self.core_error(e))?;
            if let Err(error) = sent {
                if ended && kind != InstallKind::CatalogCopy {
                    self.rt
                        .drain_secret_revocations()
                        .map_err(|e| self.core_error(e))?;
                }
                if error.refusal_code() == Some(SECRET_CARD_UNSUPPORTED) {
                    let message = match error {
                        WireError::Refused { message, .. }
                            if message == FLEET_STATEMENT_CARD_UNSUPPORTED_MESSAGE =>
                        {
                            FLEET_STATEMENT_CARD_UNSUPPORTED_MESSAGE
                        }
                        _ => SECRET_CARD_UNSUPPORTED_MESSAGE,
                    };
                    return Err(secret_card_unsupported(message));
                }
                return Err(
                    if let Some(code) = error
                        .refusal_code()
                        .filter(|_| ended && kind == InstallKind::Flow)
                    {
                        OpError::new(
                            "consent_refused",
                            format!("Cingulate refused the install card: {code}"),
                        )
                    } else {
                        consent_unavailable("Cingulate did not confirm the install card")
                    },
                );
            }
            return Ok(true);
        }
        Ok(false)
    }

    fn finish_filing(
        &self,
        kind: InstallKind,
        id: &str,
        version: u32,
        hash: &[u8; 32],
        new: bool,
        filing: Filing,
    ) -> OpResult {
        let (filing, _) = self.send_filing(filing)?;
        let mut deferred_attempt = None;
        let (state, card, outcome, approval, install_id) = match filing {
            Filing::Approved { card, approval } => {
                let install_id = if kind == InstallKind::Flow && approval["kind"] == "policy" {
                    self.rt
                        .store()
                        .read(|conn| {
                            Ok(conn.query_row(
                                "SELECT install_id FROM installs WHERE flow_id=?1 AND version=?2",
                                rusqlite::params![id, version],
                                |row| row.get::<_, Option<String>>(0),
                            )?)
                        })
                        .map_err(|e| self.core_error(e))?
                } else {
                    None
                };
                ("approved", card, "approved", Some(approval), install_id)
            }
            Filing::Declined(card) => ("declined", card, "declined", None, None),
            Filing::Filed(attempt) => (
                "pending",
                Some(attempt.card),
                "card_raised",
                None,
                Some(attempt.install_id),
            ),
            Filing::DeferredPersonaOff { attempt } => {
                deferred_attempt = attempt;
                ("pending", None, "deferred_persona_off", None, None)
            }
            Filing::Send(_) | Filing::New | Filing::Idle => {
                return Err(consent_unavailable(
                    "the install attempt changed before filing completed",
                ));
            }
        };
        let fields: Value = card
            .as_ref()
            .and_then(|c| serde_json::from_str(&c.card).ok())
            .unwrap_or(Value::Null);
        let no_card = approval.as_ref().is_some_and(|approval| {
            matches!(approval["kind"].as_str(), Some("policy" | "persona"))
        });
        let mut reply = json!({
            "flow_id": id, "version": version, "code_hash": code_hash_hex(hash),
            "state": state, "outcome": outcome, "new": new,
            "card_id": card.as_ref().filter(|_| !no_card).map(|c| &c.card_id),
            "attempt": card.as_ref().and_then(|c| c.attempt).or(deferred_attempt),
            "warnings": fields["warnings"], "dry_run": fields["dry_run_summary"],
        });
        if let Some(approval) = approval {
            reply["approval"] = approval;
            if kind == InstallKind::Flow && self.removed_by_operator(id)? {
                reply["note"] = json!(STAYS_REMOVED_NOTE);
            }
        }
        if let Some(card) = card.as_ref() {
            if card.waiting_on_keys() {
                reply["waiting_on"] = json!("keys");
            } else if outcome == "card_raised"
                && kind == InstallKind::Flow
                && self.removed_by_operator(id)?
            {
                reply["note"] = json!(REMOVED_BEFORE_NOTE);
            }
            if state == "declined"
                && let Some(reason) = card
                    .rejected_reason
                    .as_deref()
                    .and_then(basal_core::cards::key_decline_reason)
            {
                reply["reason"] = json!(reason);
            }
        }
        if let Some(install_id) = install_id {
            reply["install_id"] = json!(install_id);
        }
        Ok(reply)
    }
}

impl Module {
    fn op_install_status(&self, caller: &Caller, params: Value) -> OpResult {
        if !matches!(caller, Caller::Core | Caller::Operator)
            && !matches!(caller, Caller::Module { module_id } if module_id == "cerebellum")
        {
            return Err(OpError::not_permitted("flow.install_status", caller));
        }
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Params {
            flow_id: String,
            version: Option<u32>,
        }
        let p: Params = serde_json::from_value(params).map_err(invalid_params)?;
        if p.flow_id.is_empty() || p.version == Some(0) {
            return Err(OpError::new(
                "invalid_params",
                "flow_id and, if supplied, a positive version are required",
            ));
        }
        self.rt
            .install_status(&p.flow_id, p.version)
            .map_err(|e| self.core_error(e))
    }

    // ---- flow.dry_run --------------------------------------------------

    fn op_dry_run(&self, caller: &Caller, params: Value) -> OpResult {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Params {
            flow_id: String,
            #[serde(default)]
            version: Option<u32>,
            #[serde(default)]
            mode: Option<String>,
            #[serde(default)]
            params: Value,
            /// A synthetic trigger payload; without it a schedule flow
            /// replays its window.
            #[serde(default)]
            trigger: Option<Value>,
            /// The window to replay, as a duration (`"6h"`, `"2d"`).
            #[serde(default)]
            window: Option<String>,
        }
        let params_present = params.get("params").is_some();
        let p: Params = serde_json::from_value(params).map_err(invalid_params)?;
        let mode = match p.mode.as_deref() {
            None | Some("capture") => Mode::Capture,
            Some("live") => Mode::Live,
            Some(other) => return Err(invalid_params(format!("unknown mode {other:?}"))),
        };
        let package = match self
            .rt
            .select_package_preview(&p.flow_id, p.version, params_present)
            .map_err(|e| self.core_error(e))?
        {
            PreviewSelection::Package(package) => Some(package),
            PreviewSelection::NoPackageCandidate => None,
            PreviewSelection::FixedParams => {
                return Err(OpError::new(
                    "params_not_allowed",
                    "an instance's parameters are fixed",
                ));
            }
            PreviewSelection::SettingsVersionMismatch => {
                return Err(OpError::new(
                    "not_found",
                    "the copy has no bound settings for that version",
                ));
            }
        };
        // A copy without settings still runs as its owner, so it takes the same
        // path as a template instance.
        let package = package
            .map(|package| {
                Manifest::parse_stored(&package.manifest)
                    .map(|manifest| (package, manifest))
                    .map_err(|e| OpError::new("internal", e.to_string()))
            })
            .transpose()?
            .filter(|(package, manifest)| {
                manifest.params.is_some() || (package.copy.is_some() && !params_present)
            });
        let (version, template, standalone_template) = if let Some((package, manifest)) = package {
            let settings = package
                .copy
                .as_ref()
                .is_some_and(|copy| copy.values.is_some());
            if manifest.params.is_some() && !settings && !params_present {
                return Err(OpError::new(
                    "template_values_required",
                    "template dry runs require params",
                ));
            }
            if mode != Mode::Capture {
                return Err(OpError::not_permitted(
                    "template flow.dry_run in live mode",
                    caller,
                ));
            }
            // Read after the caller is known to be allowed, and once: the runs
            // of the dry run use the list the values were checked with.
            let read_projects = || {
                basal_core::project_folders::needed(&manifest)
                    .then(|| self.rt.read_project_folders())
                    .transpose()
                    .map_err(|_| {
                        self.template_error(
                            basal_core::templates::project_folders_unavailable().into(),
                        )
                    })
            };
            let (agent_id, values, guards, projects) = match &package.copy {
                Some(copy) => {
                    if !matches!(caller, Caller::Operator)
                        && !matches!(caller,Caller::Agent {agent_id,..} if *agent_id==copy.owner)
                    {
                        return Err(OpError::not_permitted("flow.dry_run", caller));
                    }
                    (
                        copy.owner.clone(),
                        copy.values
                            .as_deref()
                            .map(serde_json::from_str)
                            .transpose()
                            .map_err(invalid_params)?
                            .unwrap_or_default(),
                        serde_json::from_str(&copy.guards).map_err(invalid_params)?,
                        read_projects()?,
                    )
                }
                None => {
                    let Caller::Agent { agent_id, .. } = caller else {
                        return Err(OpError::not_permitted("template flow.dry_run", caller));
                    };
                    match self.rt.catalog().agent_id(agent_id) {
                        Ok(Some(id)) if id == *agent_id => {}
                        Ok(_) => {
                            return Err(OpError::new(
                                "agent_unknown",
                                "caller is not a known agent",
                            ));
                        }
                        Err(e) => return Err(agent_registry_unavailable(&e)),
                    }
                    let projects = read_projects()?;
                    let folders = projects.clone().unwrap_or_default();
                    let values = basal_core::templates::validate_values_in(
                        &manifest,
                        &p.params,
                        self.rt.config().clock.now_ms(),
                        &folders,
                    )
                    .map_err(|e| self.template_error(e.into()))?;
                    let guards = basal_core::templates::grant_guards(&manifest, &values, &folders);
                    (agent_id.clone(), values, guards, projects)
                }
            };
            let template = crate::dryrun::TemplateDryRun {
                manifest: package.manifest.clone(),
                params: values,
                guards,
                projects,
                agent_id: agent_id.clone(),
            };
            let version = InstalledVersion {
                version: package.version,
                script: package.script,
                manifest: package.manifest,
                author: agent_id,
                loop_override: false,
            };
            (version, Some(template), package.copy.is_none())
        } else {
            if params_present {
                return Err(OpError::new(
                    "params_require_package",
                    "ordinary dry runs cannot carry params",
                )
                .with_detail(Some(json!({"field":"params"}))));
            }
            // In the ordinary path capture is for the operator and owner;
            // live is operator-only because it runs ops with basal's authority.
            match (caller, mode) {
                (Caller::Operator, _) => {}
                (
                    Caller::Agent {
                        agent_id: agent, ..
                    },
                    Mode::Capture,
                ) if self.owns(agent, &p.flow_id)? => {}
                _ => {
                    return Err(OpError::not_permitted(
                        &format!("flow.dry_run in {} mode", mode.as_str()),
                        caller,
                    ));
                }
            }
            (self.pick_version(&p.flow_id, p.version, mode)?, None, false)
        };
        let trigger = match p.trigger {
            Some(payload) => DryTrigger::Synthetic(payload),
            None => DryTrigger::Schedule {
                window: p
                    .window
                    .as_deref()
                    .map(|w| {
                        duration_ms(w)
                            .and_then(|ms| u64::try_from(ms).ok())
                            .map(Duration::from_millis)
                            .ok_or_else(|| invalid_params(format!("bad window {w:?}")))
                    })
                    .transpose()?,
            },
        };
        let request = DryRunRequest {
            script: version.script,
            manifest: version.manifest,
            author: version.author,
            loop_override: version.loop_override,
            mode,
            trigger,
            now_ms: self.rt.config().clock.now_ms(),
        };
        let summary = match &template {
            Some(template) => self.dry.run_template(&request, template),
            None => self.dry.run_stored(&request),
        }
        .map_err(|e| match e {
            DryRunError::InstallRefused(e) => self.install_error(e),
            DryRunError::Invalid(m) => invalid_params(m),
            DryRunError::TriggerBodyInvalid(m) => OpError::new("trigger_body_invalid", m),
            DryRunError::Failed(m) => OpError::new("dry_run_failed", m),
        })?;
        let epoch = basal_core::Manifest::parse_stored(&request.manifest)
            .map_err(|e| OpError::new("internal", e.to_string()))?
            .state_epoch;
        let state_reset = self
            .rt
            .store()
            .read(|c| {
                basal_core::state_epoch::would_reset(c, &p.flow_id, epoch, standalone_template)
            })
            .map_err(|e| self.core_error(e))?;
        Ok(json!({
            "flow_id": p.flow_id,
            "version": version.version,
            "warnings": summary.get("warnings").cloned().unwrap_or_else(|| json!([])),
            "summary": summary,
            "state_reset": state_reset,
        }))
    }

    /// An unnamed preview uses the restored pin, the approved version, or the
    /// newest installed version, in that order. Copied approval permits capture
    /// but cannot authorize live queries.
    fn pick_version(
        &self,
        flow_id: &str,
        version: Option<u32>,
        mode: Mode,
    ) -> Result<InstalledVersion, OpError> {
        let found = self
            .rt
            .store()
            .read(|c| {
                let sql = "SELECT i.version,i.script,i.manifest,i.author,i.loop_override,
                        i.version IS w.version OR COALESCE(i.version<w.version AND i.approved_at IS NOT NULL,0)
                    FROM installs i LEFT JOIN restored_customs w USING(flow_id)
                    WHERE i.flow_id=?1 AND (?2 IS NULL OR i.version=?2)
                    ORDER BY (i.version IS w.version) DESC,(i.state='approved') DESC,i.version DESC LIMIT 1";
                Ok(c.query_row(
                    sql,
                    rusqlite::params![flow_id, version.map(i64::from)],
                    |r| {
                        Ok((
                            r.get::<_, i64>(0)?,
                            r.get::<_, String>(1)?,
                            r.get::<_, String>(2)?,
                            r.get::<_, String>(3)?,
                            r.get::<_, i64>(4)?,
                            r.get::<_, bool>(5)?,
                        ))
                    },
                )
                .optional()?)
            })
            .map_err(|e| self.core_error(e))?;
        let Some((v, script, manifest, author, loop_override, copied_approval)) = found else {
            return Err(OpError::new(
                "not_found",
                format!("no installed version of {flow_id}"),
            ));
        };
        if mode == Mode::Live && copied_approval {
            return Err(self.install_error(InstallError::RestoredApprovalRequired));
        }
        Ok(InstalledVersion {
            version: u32::try_from(v).map_err(|_| OpError::new("internal", "bad version"))?,
            script,
            manifest,
            author,
            loop_override: loop_override != 0,
        })
    }

    // ---- approved manifest queries -------------------------------------

    fn op_private_content_providers(&self, caller: &Caller, params: Value) -> OpResult {
        if !matches!(caller, Caller::Module { module_id } if module_id == "broca") {
            return Err(OpError::new(
                "not_permitted",
                "flow.private_content_providers requires an attested unscoped broca route",
            ));
        }
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Params {
            flow_id: String,
        }
        let p: Params = serde_json::from_value(params).map_err(invalid_params)?;
        let approved = self
            .rt
            .store()
            .read(|c| basal_core::install::approved(c, &p.flow_id))
            .map_err(|e| self.core_error(e))?;
        let Some(approved) = approved else {
            return Err(OpError::new(
                "flow_not_approved",
                "no approved flow private-content providers",
            ));
        };
        let parsed = Manifest::parse_stored(&approved.manifest)
            .map_err(|e| OpError::new("internal", format!("approved manifest: {e}")))?;
        Ok(json!({
            "flow_id": p.flow_id,
            "version": approved.version,
            "code_hash": code_hash_hex(&approved.code_hash),
            "providers": parsed.private_content_providers,
        }))
    }

    fn op_audience(&self, caller: &Caller, params: Value) -> OpResult {
        if !matches!(caller, Caller::Module { module_id } if module_id == "plexus") {
            return Err(OpError::new(
                "flow_audience_caller_refused",
                format!(
                    "flow.audience requires reserved:plexus; caller was {}",
                    caller.label()
                ),
            ));
        }
        let invalid = |message: String| OpError::new("flow_audience_invalid_request", message);
        let fields = params
            .as_object()
            .ok_or_else(|| invalid("flow.audience params must be an object".into()))?;
        if let Some(extra) = fields.keys().find(|key| *key != "flow_id") {
            return Err(invalid(format!("unknown field {extra}")));
        }
        let flow_id = params["flow_id"]
            .as_str()
            .filter(|id| !id.trim().is_empty())
            .ok_or_else(|| invalid("flow_id must be a nonempty string".into()))?;
        let manifest = self
            .rt
            .store()
            .read(|c| {
                Ok(c.query_row(
                    "SELECT i.manifest FROM flows f LEFT JOIN installs i
                 ON i.flow_id=f.flow_id AND i.version=f.approved_version AND i.state='approved'
                 WHERE f.flow_id=?1",
                    [flow_id],
                    |r| r.get::<_, Option<String>>(0),
                )
                .optional()?)
            })
            .map_err(|e| self.core_error(e))?;
        let no_install = || format!("flow {flow_id} has no approved installation");
        let manifest = match manifest {
            Some(Some(manifest)) => manifest,
            Some(None) => return Err(OpError::new("flow_not_approved", no_install())),
            None => return Err(OpError::new("flow_unknown", no_install())),
        };
        let parsed = Manifest::parse_stored(&manifest)
            .map_err(|e| OpError::new("internal", format!("approved manifest: {e}")))?;
        let audience = match parsed.audience {
            Some(Audience::Global {}) => json!({"kind":"global"}),
            Some(Audience::Agent { id }) => json!({"agent_id":id,"kind":"agent"}),
            Some(Audience::Workspace { id }) => {
                let mut projects = self.catalog.workspace_project_ids(&id).map_err(|_| {
                    OpError::new(
                        "flow_audience_unavailable",
                        "workspace membership is unavailable",
                    )
                })?;
                projects.sort_unstable();
                projects.dedup();
                json!({"kind":"workspace","project_ids":projects,"workspace_id":id})
            }
            None => {
                return Err(OpError::new(
                    "flow_not_approved",
                    format!("flow {flow_id}'s approved version declares no delivery audience"),
                ));
            }
        };
        // Plexus keys its cache on the delivery audience, not on the install version.
        let mut reply = json!({"audience":audience,"flow_id":flow_id});
        reply.sort_all_objects();
        reply["revision"] = json!(format!("sha256:{:x}", Sha256::digest(reply.to_string())));
        Ok(reply)
    }

    // ---- flow.list -----------------------------------------------------

    // Names and visibility are for the tool's text, not the structured reply.
    pub(crate) fn handle_flow_list(
        &self,
        caller: &Caller,
        params: Value,
        tool_text: bool,
    ) -> Result<(Value, FlowListText), OpError> {
        let result = self.op_list(caller, params, tool_text);
        trace_refusal(caller, "flow.list", &result);
        result
    }

    fn op_list(
        &self,
        caller: &Caller,
        params: Value,
        tool_text: bool,
    ) -> Result<(Value, FlowListText), OpError> {
        let owner = match caller {
            Caller::Operator => None,
            Caller::Agent { agent_id, .. } => Some(agent_id.as_str()),
            Caller::Local | Caller::OperatorApp => Some(LOCAL_AUTHOR),
            Caller::Core | Caller::Module { .. } | Caller::Other(_) => {
                return Err(OpError::not_permitted("flow.list", caller));
            }
        };
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Params {
            flow_ids: Option<Vec<String>>,
        }
        let p: Params = serde_json::from_value(params).map_err(invalid_params)?;
        let as_of = self.rt.config().clock.now_ms();
        // Copy the live runs' state before opening SQLite: it is read under each
        // run's mutex, which must be acquired before the database connection.
        let candidates = self.rt.reconcile_candidates();
        let show_templates =
            tool_text && p.flow_ids.is_none() && matches!(caller, Caller::Agent { .. });
        // Flows that are over stay in the store for their history. The tool leaves
        // them out unless it is asked for them by id, so an agent sees what runs.
        let leave_out_over = tool_text && p.flow_ids.is_none();
        let ids = p.flow_ids.map(|ids| serde_json::json!(ids).to_string());
        let (entries, over_instances, displays, moved, settable) = self.rt.store().read(|c| {
            let reconcile = basal_core::ops::reconcile_flows(c, &candidates)?;
            // The flows that are over pile up, so they are only counted here,
            // before anything more is read or built for the listed ones.
            let mut over_instances = 0;
            let ids = if leave_out_over {
                let mut stmt = c.prepare(&format!(
                    "SELECT f.flow_id,{FLOW_OVER},f.package IS NOT NULL AND t.params IS NOT NULL
                     FROM flows f LEFT JOIN template_instances t ON t.flow_id=f.flow_id
                     WHERE {}",
                    listed_flows(ids.is_some())
                ))?;
                let mut rows = stmt.query(rusqlite::params![ids, owner, as_of])?;
                let mut listed = Vec::new();
                while let Some(r) = rows.next()? {
                    if r.get::<_, Option<String>>(1)?.is_none() {
                        listed.push(r.get::<_, String>(0)?);
                    } else if r.get(2)? {
                        over_instances += 1;
                    }
                }
                Some(json!(listed).to_string())
            } else {
                ids
            };
            let moved = basal_core::agent_move::waiting::sentences(c, ids.as_deref(), as_of)?;
            let mut stmt = c.prepare(&format!(
                "SELECT f.flow_id,f.approved_version,f.state='enabled',f.disabled_by,f.disabled_reason,f.disabled_at,
                    (SELECT MAX(i.version) FROM installs i WHERE i.flow_id=f.flow_id AND i.state='validated' AND NOT EXISTS(SELECT 1 FROM install_cards c WHERE c.flow_id=i.flow_id AND c.version=i.version AND c.state<>'pending')),
                    r.run_id,r.state,r.ended_at,f.agent_retirement,f.state_epoch,r.error_kind,r.error_detail,{FLOW_OVER},
                    f.package,t.params,t.expires_at,f.owner,a.approval_kind,a.approval_rule,{BOUND_PARAMS}
                    FROM flows f LEFT JOIN run_history r ON r.run_id=(SELECT run_id FROM run_history WHERE flow_id=f.flow_id ORDER BY admit_seq DESC,run_id DESC LIMIT 1)
                    LEFT JOIN template_instances t ON t.flow_id=f.flow_id
                    LEFT JOIN installs a ON a.flow_id=f.flow_id AND a.version=f.approved_version
                    WHERE {} ORDER BY f.flow_id",
                listed_flows(ids.is_some())
            ))?;
            let rows = stmt.query_and_then(rusqlite::params![ids, owner, as_of], |r| {
                let flow_id: String = r.get(0)?;
                let approved: Option<u32> = r.get(1)?;
                let disabled_by: Option<String> = r.get(3)?;
                let run_id: Option<String> = r.get(7)?;
                let mut last_run = match run_id {
                    Some(run_id) => json!({"run_id":run_id,"state":r.get::<_, String>(8)?,"ended_at":r.get::<_, i64>(9)?}),
                    None => Value::Null,
                };
                // A run that did not succeed carries why, so the owner can
                // see the cause without opening the run; a successful run
                // reports both fields as null.
                if last_run["state"].is_string() {
                    let failed = last_run["state"] != "succeeded";
                    let kind = r.get::<_, Option<String>>(12)?.filter(|_| failed);
                    let detail = r.get::<_, Option<String>>(13)?.filter(|_| failed);
                    last_run["error_kind"] = json!(kind);
                    last_run["error"] = json!(detail.map(|d| phone_flows::failure_line(&d)));
                }
                let row = json!({
                    "flow_id": flow_id,
                    "state": flow_state(approved, r.get(2)?),
                    "approved_version": approved,
                    "pending_version": r.get::<_, Option<u32>>(6)?,
                    "disabled": match disabled_by {
                        Some(by) => {
                            let stored: Option<String> = r.get(4)?;
                            let replacement = basal_core::flow_actions::replacement_pause(c, &flow_id, &by, stored.as_deref())?;
                            json!({
                                "by": disabled_kind(&by),
                                "reason": disabled_reason(&by, stored.as_deref(), moved.get(&flow_id).cloned(), replacement),
                                "at": r.get::<_, Option<i64>>(5)?,
                            })
                        }
                        None => Value::Null,
                    },
                    "last_run": last_run,
                    "needs_reconcile": reconcile.contains(&flow_id),
                    "agent_retirement": r.get::<_, Option<String>>(10)?,
                    "state_epoch": r.get::<_, u32>(11)?,
                    "over": r.get::<_, Option<String>>(14)?,
                });
                let instance = r.get::<_, Option<String>>(15)?.map(|package| Ok::<_, rusqlite::Error>((
                    package,r.get::<_,Option<String>>(16)?,r.get::<_,Option<i64>>(17)?,r.get::<_,Option<String>>(18)?,r.get::<_,Option<String>>(21)?,
                ))).transpose()?;
                let approval = approved.map(|_| Ok::<_, rusqlite::Error>(
                    basal_core::install_policy::approval_view(r.get(19)?, r.get(20)?),
                )).transpose()?;
                Ok((row, instance, approval))
            })?.collect::<basal_core::Result<Vec<_>>>()?;
            // One read for all listed flows, not one for each: ended template
            // instances stay listed, so their number keeps growing.
            let listed = json!(rows.iter().map(|(row, ..)| &row["flow_id"]).collect::<Vec<_>>()).to_string();
            let mut losses = basal_core::grant_loss::open_losses_of(c, &listed)?;
            let mut install_checks = basal_core::install_policy::check_errors_of(c, &listed)?;
            let mut install_cards = install_cards_of(c, &listed)?;
            let holds = basal_core::install_status::holds(c, &listed)?;
            let mut display_cache = copy_display::ApprovedDisplays::default();
            let mut displays = BTreeMap::new();
            let mut settable = BTreeMap::new();
            let mut entries = Vec::with_capacity(rows.len());
            for (mut row, instance, approval) in rows {
                let flow_id = row["flow_id"].as_str().expect("flow id from store").to_owned();
                if let Some((package, params, expires_at, owner, bound)) = instance {
                    let version = row["approved_version"].as_u64().map(|version| version as u32);
                    if tool_text {
                        let bound: Option<Value> = bound
                            .map(|bound| serde_json::from_str(&bound))
                            .transpose()
                            .map_err(|e| CoreError::Corrupt(e.to_string()))?;
                        if let Some(values) = &bound
                            && params.is_none()
                            && version.is_some()
                            && row["over"].is_null()
                            && !moved.contains_key(&flow_id)
                            && let Some(text) =
                                basal_core::display::approved_source(c, &package, version)?
                            && basal_core::templates::sets_ensured_copy(
                                &Manifest::parse_stored(&text)
                                    .map_err(|e| CoreError::Corrupt(e.to_string()))?,
                            )
                        {
                            settable.insert(
                                flow_id.clone(),
                                SettableCopy {
                                    template: package.clone(),
                                    values: values.clone(),
                                },
                            );
                        }
                        if let Some(manifest) = display_cache.get(c, &package, version)? {
                            let bound = bound.unwrap_or_default();
                            displays.insert(flow_id.clone(), (manifest, owner, bound));
                        }
                    }
                    if let Some(params) = params {
                        row["template"] = json!(package);
                        row["version"] = row["approved_version"].clone();
                        row["params"] = serde_json::from_str(&params).map_err(|e|CoreError::Corrupt(e.to_string()))?;
                        row["expires_at"] = json!(expires_at.and_then(basal_core::templates::instance_deadline));
                    }
                }
                row["grant_losses"] = json!(losses.remove(&flow_id).unwrap_or_default());
                row["approval"] = json!(approval);
                row["install_checks"] = json!(install_checks.remove(&flow_id).unwrap_or_default());
                row["install_cards"] = json!(install_cards.remove(&flow_id).unwrap_or_default());
                if let Some(body) = row["agent_retirement"].as_str() {
                    row["agent_retirement"] = serde_json::from_str(body)
                        .map_err(|e| CoreError::Corrupt(e.to_string()))?;
                }
                if let Some(hold) = holds.get(&flow_id) {
                    row["install_hold"] = json!(hold);
                }
                entries.push(row);
            }
            Ok((entries, over_instances, displays, moved, settable))
        }).map_err(|e| self.core_error(e))?;
        let mut text = FlowListText {
            over_instances,
            waiting: moved,
            settable,
            ..FlowListText::default()
        };
        if show_templates {
            text.templates = self
                .rt
                .store()
                .read(|c| phone_flows::startable_templates(c, as_of))
                .map_err(|e| self.core_error(e))?;
        }
        let mut agent_names = BTreeMap::new();
        for entry in &entries {
            let flow_id = entry["flow_id"].as_str().expect("flow id from store");
            if let Some((manifest, owner, bound)) = displays.get(flow_id)
                && let Some(name) = copy_display::copy_name(
                    manifest,
                    bound,
                    owner.as_deref(),
                    &mut agent_names,
                    |id| self.agent_display_profile(id),
                )
            {
                text.names.insert(flow_id.to_owned(), name.text);
            }
        }
        Ok((json!({"as_of": as_of, "flows": entries}), text))
    }

    // ---- flow.health ---------------------------------------------------

    /// `flow.health`. prefrontal polls it on its own route to decide
    /// whether a flow's claim on a source still holds, and treats any reply
    /// it cannot decode as unhealthy. So the fields of that contract are
    /// always present with fixed types: `as_of` (RFC 3339, UTC) and, per
    /// flow, `flow_id`, `state` (`enabled`, `disabled`, or `unapproved`),
    /// `last_run` (`{outcome, at}` or null),
    /// `oldest_overdue_age_ms` (0 when nothing is overdue),
    /// `consecutive_failures`, and the booleans `needs_reconcile`,
    /// `overflowed` and `auto_disabled`. Everything else in the reply is for
    /// the operator, and core ignores it.
    fn op_health(&self, caller: &Caller, params: Value) -> OpResult {
        if !matches!(caller, Caller::Operator | Caller::Core) {
            return Err(OpError::not_permitted("flow.health", caller));
        }
        #[derive(Deserialize, Default)]
        #[serde(deny_unknown_fields)]
        struct Params {
            /// The flows to report; absent means every flow. A flow basal
            /// does not know is left out.
            #[serde(default)]
            flow_ids: Option<Vec<String>>,
        }
        let p: Params = if params.is_null() {
            Params::default()
        } else {
            serde_json::from_value(params).map_err(invalid_params)?
        };
        let now = self.rt.config().clock.now_ms();
        let as_of = rfc3339(now)?;
        let flows = match &p.flow_ids {
            Some(ids) => self.rt.flow_health_of(ids),
            None => self.rt.flow_health(),
        }
        .map_err(|e| self.core_error(e))?;
        let listed = json!(flows.iter().map(|f| &f.flow_id).collect::<Vec<_>>()).to_string();
        let mut cards = self
            .rt
            .store()
            .read(|c| install_cards_of(c, &listed))
            .map_err(|e| self.core_error(e))?;
        let ages = self.rt.run_ages().map_err(|e| self.core_error(e))?;
        let health = self.rt.health().map_err(|e| self.core_error(e))?;
        let mut entries = Vec::with_capacity(flows.len());
        for f in flows {
            let last_run = match f.last_run {
                Some(r) => json!({
                    "outcome": r.state,
                    "at": rfc3339(r.ended_at)?,
                    "run_id": r.run_id,
                    "error_kind": r.error_kind,
                }),
                None => Value::Null,
            };
            // The closed state set: `unapproved` while no version is
            // approved (its card pending or declined), whatever the flow
            // row's own switch says, since nothing can run; otherwise
            // `enabled` or `disabled`. Core reads any state but `enabled`
            // as unhealthy, so a flow nobody approved never looks healthy.
            let state = flow_state(f.approved_version, f.enabled);
            entries.push(json!({
                "flow_id": f.flow_id,
                "state": state,
                "last_run": last_run,
                "oldest_overdue_age_ms": f.oldest_overdue_ms.unwrap_or(0),
                "consecutive_failures": f.consecutive_failures,
                "waiting_reason": f.waiting_reason,
                "grant_losses": f.grant_losses,
                "agent_retirement": f.agent_retirement,
                "needs_reconcile": !f.needs_reconcile.is_empty(),
                "event_backlog": f.event_backlog,
                "skipped_before_install": f.skipped_before_install,
                "filtered_out": f.filtered_out,
                "stale_dropped": f.stale_dropped,
                "event_overflow": f.event_overflow,
                "overflowed": f.event_overflow > 0,
                "auto_disabled": f.auto_disabled,
                "needs_reconcile_runs": f.needs_reconcile,
                "owner": f.owner,
                "approved_version": f.approved_version,
                "state_epoch": f.state_epoch,
                "last_state_reset_at": f.last_state_reset_at.map(rfc3339).transpose()?,
                "approval": f.approval,
                "install_checks": f.install_checks,
                "install_cards": cards.remove(&f.flow_id).unwrap_or_default(),
                "disabled_by": f.disabled_by,
                // Who disabled the flow, by kind (operator, the owning
                // agent, or auto for the runtime's own saturation
                // disable), and why: core can tell a flow stopped by its
                // author from one stopped for it.
                "disabled": f.disabled_by.as_deref().map(|by| json!({
                    "by": disabled_kind(by),
                    "actor": by,
                    "reason": f.disabled_reason,
                })),
            }));
        }
        let pool = self.pool.stats();
        Ok(json!({
            "as_of": as_of,
            "worker_confinement": self.pool.worker_confinement(),
            "flows": entries,
            "runs": {
                "by_state": health.runs,
                "oldest_pending_ms": ages.oldest_pending_ms,
                "oldest_suspended_ms": ages.oldest_suspended_ms,
                "oldest_needs_reconcile_ms": ages.oldest_needs_reconcile_ms,
                "unknown_calls": health.unknown_calls.len(),
                "open_obligations": health.open_obligations.len(),
                "quarantined": health.quarantined,
            },
            "draining": health.draining,
            "pool": {
                "live": pool.live,
                "spares": pool.spares,
                "spawning": pool.spawning,
                "busy": pool.busy,
                "spawn_error": pool.spawn_error,
                "spawn_retry_in_ms": pool.spawn_retry_in_ms,
                "bound": pool.bound.iter().map(|(f, n)| json!({"flow_id": f, "idle": n})).collect::<Vec<_>>(),
            },
            "metrics": self.metrics.to_json(),
            "active_activations": self.engine.active_count(),
        }))
    }

    // ---- flow.reconcile ------------------------------------------------

    fn op_reconcile(&self, caller: &Caller, params: Value) -> OpResult {
        if *caller != Caller::Operator {
            return Err(OpError::not_permitted("flow.reconcile", caller));
        }
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Params {
            run_id: String,
            position: Option<u64>,
            resolution: Value,
        }
        let p: Params = serde_json::from_value(params).map_err(invalid_params)?;
        let Some(position) = p.position else {
            let retrigger = match p.resolution.as_str() {
                Some("cancel") => false,
                Some("retrigger") => true,
                _ => {
                    return Err(invalid_params(
                        "run-level resolution is cancel or retrigger",
                    ));
                }
            };
            let admission = self
                .rt
                .reconcile_history_lost(&p.run_id, retrigger, &caller.label())
                .map_err(|e| self.core_error(e))?;
            let admission = admission.map(|a| {
                use basal_core::admission::Admission;
                match a {
                    Admission::Admitted { run_id } => json!({"state":"admitted","run_id":run_id}),
                    Admission::Duplicate { run_id } => json!({"state":"duplicate","run_id":run_id}),
                    Admission::Tombstoned { run_id } => {
                        json!({"state":"tombstoned","run_id":run_id})
                    }
                    Admission::Draining => json!({"state":"draining"}),
                    Admission::NotApproved => json!({"state":"not_approved"}),
                    Admission::Disabled => json!({"state":"disabled"}),
                    Admission::RateLimited => json!({"state":"rate_limited"}),
                    Admission::StateBusy => json!({"state":"state_busy"}),
                    Admission::Frozen => json!({"state":"frozen"}),
                    Admission::RestorePending => json!({"state":"restore_pending"}),
                }
            });
            return Ok(json!({"run_id": p.run_id, "state": "cancelled", "admission": admission}));
        };
        let resolution = match &p.resolution {
            Value::String(s) if s == "not_applied" => Resolution::NotApplied,
            Value::String(s) if s == "cancel" => Resolution::Cancel,
            Value::Object(o) if o.len() == 1 && o.contains_key("observed_result") => {
                let observed = &o["observed_result"];
                let settlement = match observed.get("settlement").and_then(Value::as_str) {
                    Some("fulfilled") => Settlement::Fulfilled,
                    Some("rejected") => Settlement::Rejected,
                    _ => {
                        return Err(invalid_params(
                            "observed_result needs settlement fulfilled or rejected",
                        ));
                    }
                };
                let value = observed.get("value").cloned().unwrap_or(Value::Null);
                let text = JsonText::new(value.to_string()).map_err(invalid_params)?;
                Resolution::ObservedResult(HostOutcome {
                    usage: None,
                    settlement,
                    value: text,
                })
            }
            _ => {
                return Err(invalid_params(
                    "resolution is \"not_applied\", \"cancel\" or {\"observed_result\": {settlement, value}}",
                ));
            }
        };
        let state = self
            .rt
            .reconcile(&p.run_id, position, resolution, &caller.label())
            .map_err(|e| self.core_error(e))?;
        Ok(json!({ "run_id": p.run_id, "state": state.as_str() }))
    }

    // ---- flow.drain ----------------------------------------------------

    fn op_drain(&self, caller: &Caller, params: Value) -> OpResult {
        if *caller != Caller::Operator {
            return Err(OpError::not_permitted("flow.drain", caller));
        }
        #[derive(Deserialize, Default)]
        #[serde(deny_unknown_fields)]
        struct Params {
            #[serde(default)]
            resume: bool,
        }
        let p: Params = if params.is_null() {
            Params::default()
        } else {
            serde_json::from_value(params).map_err(invalid_params)?
        };
        if p.resume {
            self.rt.undrain().map_err(|e| self.core_error(e))?;
            return Ok(json!({ "draining": false }));
        }
        let unfinished = self.rt.drain().map_err(|e| self.core_error(e))?;
        Ok(json!({ "draining": true, "unfinished": unfinished }))
    }

    fn op_persona_switch(&self, caller: &Caller, params: Value) -> OpResult {
        // The same admission and refusal codes as the desktop's Flows screens.
        phone_flows::operator(caller, "flow.persona.switch")?;
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Params {
            package: String,
            persona_id: String,
            on: bool,
        }
        let p: Params = serde_json::from_value(params).map_err(invalid_params)?;
        let unexpected =
            |e| flow_causes::error(caller, e, Fact::ChangeUnknown, Stage::ChangeMayHaveHappened);
        let (changed, instances) = self
            .rt
            .switch_persona(&p.package, &p.persona_id, p.on, &caller.label())
            .map_err(|e| {
                if matches!(e, CoreError::RestoreHomePending) {
                    self.core_error(e)
                } else {
                    unexpected(self.core_error(e))
                }
            })?
            .ok_or_else(|| {
                flow_causes::error(
                    caller,
                    OpError::new(
                        "persona_unknown",
                        format!(
                            "package {} has no record for persona {}",
                            p.package, p.persona_id
                        ),
                    ),
                    Fact::PersonaUnknown,
                    Stage::BeforeChange,
                )
            })?;
        let cards = if p.on {
            self.sweep_persona_cards(&p.package, &p.persona_id)
                .map_err(unexpected)?
        } else {
            Vec::new()
        };
        Ok(
            json!({"package":p.package,"persona_id":p.persona_id,"on":p.on,
                  "changed":changed,"instances":instances,"cards":cards}),
        )
    }

    // ---- flow.disable and flow.enable ----------------------------------

    /// Who disables or enables a flow: its owning agent, or a caller that may
    /// also uninstall it. The core checks ownership again in the transaction
    /// that writes, and decides there whether an owner may undo the flow's
    /// current disable.
    fn switch_actor(&self, caller: &Caller, method: &str, flow_id: &str) -> Result<Actor, OpError> {
        match caller {
            Caller::Agent { agent_id, .. } if self.owns(agent_id, flow_id)? => {
                Ok(Actor::Agent(agent_id.clone()))
            }
            _ => phone_flows::operator_actor(caller, method),
        }
    }

    fn op_disable(&self, caller: &Caller, params: Value) -> OpResult {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Params {
            flow_id: String,
            #[serde(default)]
            reason: Option<String>,
        }
        let p: Params = serde_json::from_value(params).map_err(invalid_params)?;
        let actor = self.switch_actor(caller, "flow.disable", &p.flow_id)?;
        self.refuse_moving_flow_for(&p.flow_id, Some(caller))?;
        let reason = p.reason.unwrap_or_else(|| "disabled by request".into());
        let changed = self
            .rt
            .disable_flow(&p.flow_id, &actor, &reason)
            .map_err(|e| self.flow_change_error(caller, e))?;
        Ok(json!({ "flow_id": p.flow_id, "state": "disabled", "changed": changed }))
    }

    fn op_enable(&self, caller: &Caller, params: Value) -> OpResult {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Params {
            flow_id: String,
        }
        let p: Params = serde_json::from_value(params).map_err(invalid_params)?;
        let actor = self.switch_actor(caller, "flow.enable", &p.flow_id)?;
        self.refuse_moving_flow_for(&p.flow_id, Some(caller))?;
        let changed = self
            .rt
            .enable_flow_as(&p.flow_id, &actor)
            .map_err(|e| self.flow_change_error(caller, e))?;
        Ok(json!({ "flow_id": p.flow_id, "state": "enabled", "changed": changed }))
    }
}

/// The author basal records for a flow a local caller installs. Ownership
/// compares recorded authors with agent ids, so this label is shaped like
/// basal's actor labels (`operator:...`, `agent:...`) rather than like an
/// agent's name, to keep it from being mistaken for one.
pub const LOCAL_AUTHOR: &str = "local:unverified";

const RESTORE_HERE_MAX_IDS: usize = 1000;
const RESTORE_HERE_MAX_LINE_BYTES: usize = 65_536;

/// Used for both a wrong caller and a route-level admission failure so
/// refusals carry no caller labels or route details.
pub(crate) fn restore_here_not_permitted() -> OpError {
    OpError::new(
        "not_permitted",
        "restore.here requires an unscoped local direct management route",
    )
}

fn restore_here_rows(ids: Vec<String>) -> OpResult {
    if ids.len() > RESTORE_HERE_MAX_IDS {
        return Ok(restore_here_refusal("here_too_large"));
    }
    let reply = if ids.is_empty() {
        json!({"here_now":[]})
    } else {
        // The plan must cover all ids, including those beyond the first
        // 200 shown to the person. The digest includes every id.
        let Ok(row) = cortexkit_restore::answer::HereNow::from_all("automations", ids, None) else {
            return Ok(restore_here_refusal("here_unreadable"));
        };
        json!({"here_now":[row]})
    };
    // The wire reply body for `restore.here` is the bare object (no
    // `{"result":...}` envelope); its complete line adds a newline byte.
    let encoded = serde_json::to_vec(&reply)
        .map_err(|_| OpError::new("internal", "restore.here could not encode its reply"))?;
    if encoded.len() + 1 > RESTORE_HERE_MAX_LINE_BYTES {
        return Ok(restore_here_refusal("here_too_large"));
    }
    Ok(reply)
}

fn restore_here_refusal(code: &str) -> Value {
    json!({"here_now":[],"refused":{"code":code}})
}

enum RestoreHereRead {
    Inventory(basal_core::restore_inventory::RestoreLossInventory),
    Failed(RestoreHereReadFailure),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RestoreHereReadFailure {
    DamagedStore,
    IndeterminateOwnership,
    StoreFailure,
}

/// Only SQLite's own `SQLITE_CORRUPT` and `SQLITE_NOTADB` codes count as a
/// confirmed damaged database. Busy, locked, schema, I/O and other errors do
/// not, and message text is never inspected.
fn is_damaged_store_error(error: &rusqlite::Error) -> bool {
    matches!(
        error,
        rusqlite::Error::SqliteFailure(code, _)
            if matches!(
                code.code,
                rusqlite::ErrorCode::DatabaseCorrupt | rusqlite::ErrorCode::NotADatabase
            )
    )
}

fn restore_here_read_failure(
    error: basal_core::restore_inventory::RestoreInventoryError,
) -> RestoreHereReadFailure {
    use basal_core::restore_inventory::RestoreInventoryError;
    match error {
        RestoreInventoryError::IndeterminateOwnership => {
            RestoreHereReadFailure::IndeterminateOwnership
        }
        RestoreInventoryError::Sqlite(error) if is_damaged_store_error(&error) => {
            RestoreHereReadFailure::DamagedStore
        }
        RestoreInventoryError::Sqlite(_) => RestoreHereReadFailure::StoreFailure,
    }
}

fn restore_here_failure_result(failure: RestoreHereReadFailure) -> OpResult {
    match failure {
        // The local store file is damaged; this is not an ownerless flow and
        // says nothing about any Fonso's retirement or identity.
        RestoreHereReadFailure::DamagedStore => Ok(json!({"here_now":[{"what":"unreadable"}]})),
        RestoreHereReadFailure::IndeterminateOwnership => {
            Ok(restore_here_refusal("here_unreadable"))
        }
        RestoreHereReadFailure::StoreFailure => Err(OpError::new(
            "store_failure",
            "restore.here could not read local automation records",
        )),
    }
}

/// The install card's author. The one place a caller becomes a card author:
///
/// - `{"operator": true}` only for the attested operator (callosum);
/// - `{"scope": <scope_ref>, "agent_id": <agent id>}` for an agent, both from
///   the scope the daemon stamped on the route it installs from. Core looks
///   the scope up in its own records and takes the agent id and its session
///   from there, so it trusts nothing basal says about either. The
///   `agent_id` only lets an app place and name the card;
/// - `{"local": true}` for a local caller: core shows the card as from an
///   unverified local caller, through the first digest sink's agent.
///
/// None of them carries a session (see [`crate::caller`] on why the route's
/// bind session is not trusted).
fn card_author<'a>(
    caller: &'a Caller,
    verified_name: Option<&'a str>,
) -> Result<card_render::Author<'a>, OpError> {
    match caller {
        Caller::Operator => Ok(card_render::Author::Operator),
        Caller::Agent {
            scope_ref,
            agent_id,
            ..
        } => Ok(card_render::Author::Scope {
            reference: scope_ref,
            agent_id,
            verified_name: verified_name.unwrap_or(agent_id),
        }),
        Caller::Local | Caller::OperatorApp => Ok(card_render::Author::Local),
        Caller::Core | Caller::Module { .. } | Caller::Other(_) => {
            Err(OpError::not_permitted("flow.install", caller))
        }
    }
}

fn trace_refusal<T>(caller: &Caller, method: &str, result: &Result<T, OpError>) {
    if let Err(e) = result {
        tracing::info!(target: "ops", caller = %caller.label(), method, "refused: {e}");
    }
}

fn agent_moving(agent: &str) -> OpError {
    OpError::new(
        "agent_moving",
        format!("agent {agent} is moving to another computer; retry after the move finishes"),
    )
    .with_detail(Some(json!({"agent_id": agent, "retryable": true})))
}

/// A SQL condition on the flow `f`: `flow.list` lists it. It takes the JSON array
/// of the chosen flow ids as `?1`, which is `NULL` if none are `chosen`, and as
/// `?2` the agent the flow must belong to, or `NULL` for anyone's.
fn listed_flows(chosen: bool) -> String {
    // The condition for chosen flows stands alone. Joined to the other one with
    // OR, it would make SQLite read every flow.
    let chosen = if chosen {
        "f.flow_id IN (SELECT value FROM json_each(?1))"
    } else {
        "?1 IS NULL"
    };
    format!(
        "{chosen} AND (?2 IS NULL OR f.owner=?2 OR (f.owner IS NULL
             AND EXISTS(SELECT 1 FROM installs WHERE flow_id=f.flow_id AND author=?2)
             AND NOT EXISTS(SELECT 1 FROM installs WHERE flow_id=f.flow_id AND author<>?2)))"
    )
}

/// Why a flow `f` with the template instance `t`, if it has one, is over at
/// `?3`, or `NULL`. Revoking an older version does not stop a replacement.
const FLOW_OVER: &str = "CASE
     WHEN f.removed<>0 AND f.removed_by IS NULL AND f.package IS NOT NULL AND t.params IS NOT NULL THEN 'ended'
     WHEN f.removed<>0 THEN 'removed'
     WHEN f.package IS NULL OR t.params IS NULL THEN NULL
     WHEN f.approved_version IS NULL AND EXISTS(SELECT 1 FROM instance_revocations v WHERE v.flow_id=f.flow_id) THEN 'revoked'
     WHEN t.expires_at<=?3 THEN 'expired' END";

/// The install cards of each flow in a JSON array of flow ids, oldest version
/// first, as `flow.list` shows them. A flow without any is left out.
fn install_cards_of(
    c: &rusqlite::Connection,
    flows: &str,
) -> basal_core::Result<BTreeMap<String, Vec<Value>>> {
    let mut cards = BTreeMap::<_, Vec<_>>::new();
    let mut statement = c.prepare(
        "SELECT flow_id,version,attempt,state,rejected_reason,disposition FROM install_cards
         WHERE flow_id IN (SELECT value FROM json_each(?1)) ORDER BY flow_id,version",
    )?;
    let mut rows = statement.query([flows])?;
    while let Some(r) = rows.next()? {
        cards.entry(r.get(0)?).or_default().push(json!({
            "version":r.get::<_, u32>(1)?,"attempt":r.get::<_, Option<i64>>(2)?,
            "state":r.get::<_, String>(3)?,"rejected_reason":r.get::<_, Option<String>>(4)?,
            "disposition":r.get::<_, Option<String>>(5)?,
        }));
    }
    Ok(cards)
}

/// Approval takes precedence over the enablement switch: an unapproved flow cannot run.
fn flow_state(approved_version: Option<u32>, enabled: bool) -> &'static str {
    match (approved_version, enabled) {
        (None, _) => "unapproved",
        (Some(_), true) => "enabled",
        (Some(_), false) => "disabled",
    }
}

/// Milliseconds since the epoch as RFC 3339 in UTC (`2026-05-01T00:00:00Z`).
fn rfc3339(ms: i64) -> Result<String, OpError> {
    jiff::Timestamp::from_millisecond(ms)
        .map(|t| t.to_string())
        .map_err(|e| OpError::new("internal", format!("time {ms} out of range: {e}")))
}

/// The kind of actor a recorded `disabled_by` names: `operator`, `auto`
/// for the runtime's own disable, `core` when core no longer stands behind
/// the flow's approved version (`basal_core::install::revoke`), `persona` for
/// the persona switch, `move` for a flow that a move of its agent stopped, or
/// `owner` for the agent that disabled its own flow.
fn disabled_kind(by: &str) -> &str {
    if by.starts_with(basal_core::install::OPERATOR_ACTOR_PREFIX) {
        "operator"
    } else if by == basal_core::install::RUNTIME_ACTOR {
        "auto"
    } else if by == "persona-off" {
        "persona"
    } else if by == basal_core::agent_move::MOVE_ACTOR {
        "move"
    } else if basal_core::install::basal_disable(by) {
        "core"
    } else {
        "owner"
    }
}

/// Render the visible stop, using a sentence rather than a local storage code.
fn disabled_reason(
    by: &str,
    stored: Option<&str>,
    moved: Option<String>,
    replacement: basal_core::flow_actions::ReplacementPause,
) -> Option<String> {
    use basal_core::flow_actions::ReplacementPause::*;

    match replacement {
        ComputerReplaced => {
            Some("This automation paused because this computer was replaced.".into())
        }
        Ordinary => Some("paused".into()),
        Unrelated => moved
            .filter(|_| by == basal_core::agent_move::MOVE_ACTOR)
            .or_else(|| stored.map(str::to_owned)),
    }
}

struct InstalledVersion {
    version: u32,
    script: String,
    manifest: String,
    author: String,
    loop_override: bool,
}

#[cfg(test)]
mod catalog_status_tests {
    use super::*;
    use crate::module::{Hosts, ModuleConfig};
    use crate::pool::{PoolConfig, ProcessSpawner};
    use crate::process::WorkerLaunch;
    use basal_core::{Config, Durability, NoHooks};
    use basal_host::{MockCatalog, MockConsent, mock::MockHost};
    use std::sync::Arc;
    use subc_protocol::scope::ScopeKind;

    pub(super) fn fixture(name: &str) -> (Module, std::path::PathBuf) {
        fixture_with_config(name, Config::default())
    }

    pub(super) fn fixture_with_config(name: &str, runtime: Config) -> (Module, std::path::PathBuf) {
        let dir = basal_testkit::harness::scratch(name);
        (fixture_at(&dir, runtime, Arc::new(MockConsent::new())), dir)
    }

    pub(super) fn fixture_at(
        dir: &std::path::Path,
        runtime: Config,
        consent: Arc<dyn basal_host::Consent>,
    ) -> Module {
        let mut pool = PoolConfig::new(dir.join("unused-worker"), WorkerLaunch::Plain);
        pool.warm_spares = 0;
        let spawner = Arc::new(ProcessSpawner::new(&pool));
        Module::start(
            ModuleConfig {
                store_path: dir.join("store.db"),
                durability: Durability::throwaway(),
                runtime,
                pool,
                engine: Default::default(),
                dry_run: crate::dryrun::DryRunConfig::new(dir.join("dry-run")),
            },
            Hosts {
                host: Arc::new(MockHost::new()),
                transport: Arc::new(crate::unconfigured::UnconfiguredTransport),
                catalog: Arc::new(MockCatalog::standard()),
                consent,
                hooks: Arc::new(NoHooks),
            },
            spawner,
        )
        .unwrap()
    }

    #[test]
    fn catalog_status_requires_prefrontal_and_catalog_registration() {
        let (module, dir) = fixture("catalog-status-op");
        let method = "package.catalog_status";
        let report = json!({"package":"watch","version":1,"state":"fresh","observed_at_ms":20});
        for caller in [
            Caller::Operator,
            Caller::Local,
            Caller::OperatorApp,
            Caller::Module {
                module_id: "cerebellum".into(),
            },
            Caller::Agent {
                agent_id: "agent-watch".into(),
                scope_ref: "head/watch".into(),
                scope_kind: ScopeKind::Head,
            },
            Caller::Other("unverified".into()),
        ] {
            assert_eq!(
                module.handle(&caller, method, report.clone()).unwrap_err(),
                OpError::not_permitted(method, &caller)
            );
        }
        let send = |params| module.handle(&Caller::Core, method, params);
        let unknown = send(report.clone()).unwrap_err();
        assert_eq!(unknown.code, "version_unregistered");
        assert_eq!(unknown.detail, Some(json!({"retryable":true})));

        let manifest = |id| {
            json!({
                "id":id, "version":1, "purpose":"Test catalog reports",
                "explanation":"Exercises package catalog report intake without filing cards.",
                "trigger":{"schedule":{"interval":"1m"}}
            })
            .to_string()
        };
        module
            .rt
            .register_package("return 1;", &manifest("plain"))
            .unwrap();
        let mut plain = report.clone();
        plain["package"] = json!("plain");
        let error = send(plain).unwrap_err();
        assert_eq!(error.code, "invalid_params");
        assert!(error.detail.is_none());

        module
            .rt
            .register_package("return 1;", &manifest("watch"))
            .unwrap();
        module
            .rt
            .seed_legacy_package_catalog(
                "watch",
                1,
                "watch-v1",
                &json!({"name":"@example/watch","version":"1.0.0","abilities":[]}),
            )
            .unwrap();
        let mut approval = report.clone();
        approval["state"] = json!("approved");
        assert_eq!(send(approval).unwrap_err().code, "invalid_params");
        assert_eq!(send(report.clone()).unwrap(), json!({"applied":true}));
        assert_eq!(send(report).unwrap(), json!({"applied":false}));
        drop(module);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn catalog_status_round_trips_through_install_status_with_pinned_samples() {
        let (module, dir) = fixture("install-status-wire");
        let package = "example--hello-flow";
        let catalog_for = |semver: &str| {
            json!({
               "name": "@example/hello-flow", "version": semver, "abilities": []
            })
        };
        let manifest = json!({
            "id":package,"version":3,"purpose":"Verify status projection",
            "explanation":"Exercise status reads after local package registration.",
            "trigger":{"schedule":{"interval":"1m"}}
        });
        module
            .rt
            .register_package("return 1;", &manifest.to_string())
            .unwrap();
        module
            .rt
            .seed_legacy_package_catalog(
                package,
                3,
                "install-example--hello-flow-3",
                &catalog_for("1.0.0"),
            )
            .unwrap();
        // Keep the original published code identity while driving the approval
        // and status reports through Basal's writing paths.
        let hex = "6c998814b5e0e52d6baa0c55261ce4bbd8211a95fea9ed8686d61592989c3cc8";
        let hash: Vec<_> = (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
            .collect();
        module
            .rt
            .store()
            .write(|tx| {
                let immutable: String = tx.query_row(
                    "SELECT sql FROM sqlite_schema WHERE name='package_versions_no_update'",
                    [],
                    |row| row.get(0),
                )?;
                tx.execute_batch("DROP TRIGGER package_versions_no_update")?;
                for table in ["package_versions", "package_approvals"] {
                    tx.execute(
                        &format!("UPDATE {table} SET code_hash=?1 WHERE package=?2 AND version=3"),
                        rusqlite::params![hash, package],
                    )?;
                }
                tx.execute_batch(&immutable)?;
                Ok(())
            })
            .unwrap();
        module.rt.approve_package_fixture(package, 3).unwrap();
        let instance = module.rt.ensure_instance(package, 3, "ALF", 1).unwrap();
        let instance = instance["flow_id"].as_str().unwrap();

        let method = "flow.install_status";
        let read = |caller: &Caller, flow, version| {
            let mut p = json!({"flow_id":flow});
            if let Some(version) = version {
                p["version"] = json!(version);
            }
            module.handle(caller, method, p).inspect(|body| {
                assert!(body.get("pack").is_none(), "pack metadata in {body}");
            })
        };
        let read_current = || {
            let expected = read(&Caller::Core, package, None).unwrap();
            for caller in [
                Caller::Core,
                Caller::Operator,
                Caller::Module {
                    module_id: "cerebellum".into(),
                },
            ] {
                for id in [package, instance] {
                    for version in [None, Some(3)] {
                        assert_eq!(
                            read(&caller, id, version).unwrap(),
                            expected,
                            "{id} {version:?}"
                        );
                    }
                }
            }
            expected
        };
        for caller in [
            Caller::Local,
            Caller::OperatorApp,
            Caller::Other("unverified".into()),
            Caller::Module {
                module_id: "another-module".into(),
            },
            Caller::Agent {
                agent_id: "ALF".into(),
                scope_ref: "head/alf".into(),
                scope_kind: ScopeKind::Head,
            },
        ] {
            assert_eq!(
                read(&caller, package, None).unwrap_err(),
                OpError::not_permitted(method, &caller)
            );
        }
        let send = |state, observed_at_ms, payload: Option<&Value>| {
            let mut p = json!({"package":package,"version":3,"state":state,"observed_at_ms":observed_at_ms});
            if let Some(catalog) = payload {
                p["catalog"] = catalog.clone();
            }
            assert_eq!(
                module
                    .handle(&Caller::Core, "package.catalog_status", p)
                    .unwrap(),
                json!({"applied":true})
            );
        };
        let bound = read_current();
        send(
            "stale",
            100,
            Some(&json!({"code":"catalog_status_stale","stale_since_ms":900100,"state":"held"})),
        );
        let held = read_current();
        send("fresh", 101, None);
        assert_eq!(read_current(), bound);
        send(
            "revoked",
            99,
            Some(&json!({"reason":"compromised","state":"revoked"})),
        );
        let revoked = read_current();
        let unknown = read(&Caller::Core, "missing", None).unwrap();
        assert_eq!(read(&Caller::Core, "missing", Some(3)).unwrap(), unknown);
        assert_eq!(read(&Caller::Core, instance, Some(4)).unwrap(), unknown);
        // Newer catalog versions awaiting cards are not pinned; an explicit
        // version names them. Pending keeps waiting, declined and expired
        // are final. The cards are filed through the real core paths, and
        // the replies below are read through the real handler as
        // `reserved:prefrontal` (Caller::Core).
        let manifest_for = |version: u32| {
            json!({
                "id": package, "version": version,
                "purpose": "Verify status projection",
                "explanation": "Exercise status reads after local package registration.",
                "changes": "Adds a scheduled readout for card-state coverage.",
                "trigger": {"schedule": {"interval": "1m"}}
            })
            .to_string()
        };
        for (version, install_id, semver) in [
            (4, "install-example--hello-flow-4", "1.0.1"),
            (5, "install-example--hello-flow-5", "1.0.2"),
            (6, "install-example--hello-flow-6", "1.0.3"),
        ] {
            module
                .rt
                .register_package("return 1;", &manifest_for(version))
                .unwrap();
            module
                .rt
                .seed_legacy_package_catalog(package, version, install_id, &catalog_for(semver))
                .unwrap();
        }
        let file_card = |version: u32, dedup: &str, request_id: &str| {
            let attempt = match module
                .rt
                .begin_install_filing(
                    InstallKind::Package,
                    package,
                    version,
                    "mock-consent",
                    &Value::Null,
                    FilingOrigin::Basal,
                )
                .unwrap()
            {
                Filing::Send(attempt) => attempt,
                other => panic!("expected a sendable card for {package} v{version}, got {other:?}"),
            };
            let binding = json!({"package": package});
            assert!(
                module
                    .rt
                    .store_install_request(
                        &attempt,
                        &json!({"binding": binding, "dedup_key": dedup}),
                        &[]
                    )
                    .unwrap()
            );
            assert!(module.rt.mark_install_sending(&attempt).unwrap().is_some());
            assert!(
                !module
                    .rt
                    .finish_install_send(&attempt, &Ok(request_id.to_owned()))
                    .unwrap()
            );
            attempt
        };
        let answer_card = |attempt: &FilingAttempt, dedup: &str, request_id: &str, choice| {
            let answer = basal_host::consent::InstallAnswer {
                kind: InstallKind::Package,
                elicitation_id: request_id.to_owned(),
                dedup_key: Some(dedup.to_owned()),
                subject: package.to_owned(),
                version: attempt.card.version,
                code_hash: code_hash_hex(&attempt.card.code_hash),
                binding: json!({"package": package}),
                attempt: attempt.attempt,
                choice,
                presence_verified: false,
            };
            assert!(
                module
                    .rt
                    .answer_install_on(
                        &basal_host::DecisionPath::Consent("mock-consent".into()),
                        &answer
                    )
                    .unwrap()
            );
        };
        let pending_attempt = file_card(
            4,
            "pending-example--hello-flow-4",
            "mock-install:pending-4:1",
        );
        assert_eq!(pending_attempt.card.version, 4);
        let declined_attempt = file_card(
            5,
            "declined-example--hello-flow-5",
            "mock-install:declined-5:1",
        );
        answer_card(
            &declined_attempt,
            "declined-example--hello-flow-5",
            "mock-install:declined-5:1",
            basal_host::consent::InstallChoice::Declined,
        );
        let expired_attempt = file_card(
            6,
            "expired-example--hello-flow-6",
            "mock-install:expired-6:1",
        );
        answer_card(
            &expired_attempt,
            "expired-example--hello-flow-6",
            "mock-install:expired-6:1",
            basal_host::consent::InstallChoice::Expired,
        );
        let read_explicit = |version| {
            let expected = read(&Caller::Core, package, Some(version)).unwrap();
            for caller in [
                Caller::Operator,
                Caller::Module {
                    module_id: "cerebellum".into(),
                },
            ] {
                assert_eq!(
                    read(&caller, package, Some(version)).unwrap(),
                    expected,
                    "version {version} {caller:?}"
                );
            }
            expected
        };
        let vectors = [
            (
                "request.json",
                json!({"method":method,"params":{"flow_id":package}}),
            ),
            ("bound.json", bound),
            ("held.json", held),
            ("revoked.json", revoked),
            ("unknown.json", unknown),
            ("pending.json", read_explicit(4)),
            ("declined.json", read_explicit(5)),
            ("expired.json", read_explicit(6)),
        ];
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-vectors/flow-install-status-v1");
        let write = std::env::var_os("BASAL_WRITE_VECTORS").is_some();
        let check_vector = |name, bytes: &str| {
            if write {
                std::fs::write(path.join(name), bytes).unwrap();
            } else {
                assert_eq!(
                    std::fs::read_to_string(path.join(name)).unwrap(),
                    bytes,
                    "{name}"
                );
            }
        };
        let mut checksums = String::new();
        for (name, value) in vectors {
            use std::fmt::Write;
            let bytes = format!("{value}\n");
            writeln!(checksums, "{:x}  {name}", Sha256::digest(bytes.as_bytes())).unwrap();
            check_vector(name, &bytes);
        }
        check_vector("SHA256SUMS", &checksums);
        drop(module);
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[cfg(test)]
mod instance_read_projection_tests {
    use super::*;
    use basal_core::{Clock, Config};
    use rusqlite::params;

    const NOW: i64 = 1_777_593_600_000;
    const DATED_END: i64 = NOW + 3_600_000;
    const BOUND: i64 = i64::MAX;

    fn fixture(name: &str) -> (Module, std::path::PathBuf) {
        let (module, dir) = super::catalog_status_tests::fixture_with_config(
            name,
            Config {
                clock: Clock::manual(NOW),
                ..Config::default()
            },
        );
        for (flow_id, package, lifetime, end) in [
            ("ongoing", "ongoing-watch", "until_stopped", BOUND),
            ("dated", "dated-watch", "1d", DATED_END),
        ] {
            let manifest = json!({
                "id":package,"version":1,"purpose":"Test deadline projections",
                "explanation":"Show the end of a template copy only when it has a deadline.",
                "trigger":{"events":[{"module":"plexus","name":"pull_request_review","version":1}]},
                "params":{"note":{"type":"string","max_bytes":100}},
                "template":{"max_per_agent":2,"max_lifetime":lifetime},
            });
            module
                .rt
                .register_package("return params.note;", &manifest.to_string())
                .unwrap();
            module
                .rt
                .store()
                .write(|tx| {
                    tx.execute(
                        "INSERT INTO flows(flow_id,created_at,owner,package,approved_version)
                         VALUES(?1,?2,'SYNAPSE',?3,1)",
                        params![flow_id, NOW, package],
                    )?;
                    tx.execute(
                        "INSERT INTO template_instances(flow_id,params,grant_guards,expires_at,current_version)
                         VALUES(?1,'{\"note\":\"test\"}','[]',?2,1)",
                        params![flow_id, end],
                    )?;
                    Ok(())
                })
                .unwrap();
        }
        (module, dir)
    }

    fn row<'a>(rows: &'a Value, flow_id: &str) -> &'a Value {
        rows.as_array()
            .unwrap()
            .iter()
            .find(|row| row["flow_id"] == flow_id)
            .unwrap()
    }

    fn assert_no_bound(reply: &Value) {
        assert!(!reply.to_string().contains(&BOUND.to_string()), "{reply}");
    }

    #[test]
    fn list_and_live_snapshot_use_null_for_ongoing_copies() {
        let (module, dir) = fixture("instance-read-projections");
        for (caller, method, field) in [
            (Caller::Operator, "flow.list", "flows"),
            (Caller::Core, "flow.instance.live", "instances"),
        ] {
            let reply = module.handle(&caller, method, json!({})).unwrap();
            let ongoing = row(&reply[field], "ongoing");
            assert_eq!(ongoing.get("expires_at"), Some(&Value::Null), "{method}");
            assert_eq!(row(&reply[field], "dated")["expires_at"], DATED_END);
            assert_no_bound(&reply);
        }
        drop(module);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn app_rows_omit_the_ongoing_deadline() {
        let (module, dir) = fixture("instance-app-projection");
        let reply = module
            .handle(&Caller::Operator, "flow.overview", json!({}))
            .unwrap();
        let ongoing = row(&reply["flows"], "ongoing");
        assert_eq!(ongoing["template"], "ongoing-watch");
        assert_eq!(ongoing.get("expires_at_ms"), None);
        assert_eq!(row(&reply["flows"], "dated")["expires_at_ms"], DATED_END);
        assert_no_bound(&reply);
        drop(module);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn ongoing_copy_can_be_previewed_without_exposing_the_storage_bound() {
        let (module, dir) = fixture("instance-preview-projection");
        let reply = module
            .handle(
                &Caller::Operator,
                "flow.dry_run",
                json!({"flow_id":"ongoing"}),
            )
            .unwrap();
        assert_eq!(reply["flow_id"], "ongoing");
        assert_no_bound(&reply);

        drop(module);
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[cfg(test)]
mod flow_list_tests {
    use super::*;
    use rusqlite::params;

    fn list(module: &Module, tool_text: bool) -> (Vec<Value>, usize) {
        let (reply, text) = module
            .handle_flow_list(&Caller::Operator, json!({}), tool_text)
            .unwrap();
        let flows = reply["flows"].as_array().unwrap().clone();
        (flows, text.over_instances)
    }

    /// Every combination of what decides whether a flow is over.
    #[test]
    fn the_tool_lists_the_flows_that_are_not_over_and_counts_the_others() {
        let (module, dir) = super::catalog_status_tests::fixture("flow-list-over");
        let mut expected = BTreeMap::new();
        module
            .rt
            .store()
            .write(|tx| {
                for n in 0..96 {
                    let (removed, by, package) = (n & 1 != 0, n & 2 != 0, n & 4 != 0);
                    let (approved, revoked) = (n & 8 != 0, n & 16 != 0);
                    let expires_at = [None, Some(1), Some(i64::MAX)][n / 32];
                    let flow = format!("flow-{n:02}");
                    tx.execute(
                        "INSERT INTO flows(flow_id,created_at,removed,removed_by,package,approved_version)
                         VALUES(?1,0,?2,?3,?4,?5)",
                        params![
                            flow,
                            removed,
                            by.then_some("operator:x"),
                            package.then_some("pack"),
                            approved.then_some(1)
                        ],
                    )?;
                    if let Some(at) = expires_at {
                        tx.execute(
                            "INSERT INTO template_instances(flow_id,params,grant_guards,expires_at)
                             VALUES(?1,'{}','[]',?2)",
                            params![flow, at],
                        )?;
                    }
                    if revoked {
                        tx.execute(
                            "INSERT INTO instance_revocations(flow_id,version,reason,revoked_at)
                             VALUES(?1,1,'test',0)",
                            [&flow],
                        )?;
                    }
                    let instance = package && expires_at.is_some();
                    let over = if removed {
                        Some(if instance && !by { "ended" } else { "removed" })
                    } else if instance && revoked && !approved {
                        Some("revoked")
                    } else if instance && expires_at == Some(1) {
                        Some("expired")
                    } else {
                        None
                    };
                    expected.insert(flow, (over, instance));
                }
                Ok(())
            })
            .unwrap();
        let (all, _) = list(&module, false);
        assert_eq!(all.len(), expected.len());
        for row in &all {
            let (over, _) = expected[row["flow_id"].as_str().unwrap()];
            assert_eq!(row["over"].as_str(), over, "{row}");
        }
        let (listed, over_instances) = list(&module, true);
        let current: Vec<_> = all
            .into_iter()
            .filter(|row| row["over"].is_null())
            .collect();
        assert!(!current.is_empty());
        assert_eq!(listed, current);
        let over = expected
            .values()
            .filter(|(over, instance)| over.is_some() && *instance);
        assert_eq!(over_instances, over.count());
        drop(module);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn an_ended_instance_costs_the_tool_much_less_than_a_listed_one() {
        let (module, dir) = super::catalog_status_tests::fixture("flow-list-ended");
        let steps = |tool_text| {
            let list = || list(&module, tool_text);
            module.rt.store().steps_for_test(list).1
        };
        let (tool, raw) = (steps(true), steps(false));
        module
            .rt
            .store()
            .write(|tx| {
                tx.execute_batch(
                    "INSERT INTO flows(flow_id,created_at,removed,package,approved_version)
                         WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<1000)
                         SELECT 'ended-'||x,0,1,'pack',1 FROM n;
                     INSERT INTO template_instances(flow_id,params,grant_guards,expires_at)
                         SELECT flow_id,'{}','[]',1 FROM flows;",
                )?;
                Ok(())
            })
            .unwrap();
        assert_eq!(list(&module, true), (vec![], 1000));
        let (tool, raw) = (steps(true) - tool, steps(false) - raw);
        assert!(tool * 2 < raw, "{tool} steps for the tool, {raw} for all");
        drop(module);
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[cfg(test)]
mod restored_home_refusal_tests;

#[cfg(test)]
mod restore_here_failure_tests {
    use super::*;
    use basal_core::restore_inventory::RestoreInventoryError;

    #[test]
    fn complete_reply_including_newline_fits_exactly_or_refuses() {
        // Escaping quotes in JSON can reach the line limit even with every
        // individual id below the restore protocol's 200-byte maximum.
        let mut exact: Vec<_> = (0..200).map(|i| format!("flow_{i:03}")).collect();
        let line_len = |ids: &[String]| {
            serde_json::to_vec(
                &serde_json::json!({"here_now":[{"what":"automations","count":ids.len(),"ids":ids}]}),
            )
            .unwrap()
            .len()
                + 1
        };
        let mut pad = 65_536 - line_len(&exact);
        for id in &mut exact {
            let quotes = (pad / 2).min(180);
            id.push_str(&"\"".repeat(quotes));
            pad -= quotes * 2;
        }
        exact[0].push_str(&"x".repeat(pad));
        assert_eq!(line_len(&exact), 65_536);
        let reply = super::restore_here_rows(exact.clone()).unwrap();
        cortexkit_restore::run::HereReply::from_value(reply.clone()).unwrap();
        assert_eq!(serde_json::to_vec(&reply).unwrap().len() + 1, 65_536);
        exact[2].push('x');
        assert_eq!(
            super::restore_here_rows(exact).unwrap(),
            serde_json::json!({"here_now":[],"refused":{"code":"here_too_large"}})
        );
    }

    fn with_code(error: rusqlite::Error, new_code: rusqlite::ErrorCode) -> rusqlite::Error {
        match error {
            rusqlite::Error::SqliteFailure(mut code, message) => {
                code.code = new_code;
                rusqlite::Error::SqliteFailure(code, message)
            }
            other => panic!("expected SqliteFailure, got {other}"),
        }
    }

    fn notadb_error(junk: &std::path::Path) -> rusqlite::Error {
        let conn = rusqlite::Connection::open(junk).unwrap();
        conn.query_row("SELECT count(*) FROM sqlite_master", [], |_| Ok(()))
            .unwrap_err()
    }

    fn assert_damaged_reply(error: rusqlite::Error) {
        assert!(is_damaged_store_error(&error));
        let failure = restore_here_read_failure(RestoreInventoryError::Sqlite(error));
        assert_eq!(failure, RestoreHereReadFailure::DamagedStore);
        let reply = restore_here_failure_result(failure).unwrap();
        assert_eq!(reply, json!({"here_now":[{"what":"unreadable"}]}));
        let row = reply["here_now"][0].as_object().unwrap();
        assert_eq!(row.len(), 1);
        assert_eq!(row.get("what"), Some(&json!("unreadable")));
    }

    #[test]
    fn only_sqlite_corrupt_and_notadb_codes_report_a_damaged_store() {
        let dir = basal_testkit::harness::scratch("restore-here-sqlite-codes");
        let junk = dir.join("not-a-database.db");
        std::fs::write(&junk, b"definitely not a sqlite database header").unwrap();

        let notadb = notadb_error(&junk);
        assert_eq!(
            notadb.sqlite_error_code(),
            Some(rusqlite::ErrorCode::NotADatabase)
        );
        assert_damaged_reply(notadb);

        let corrupt = with_code(notadb_error(&junk), rusqlite::ErrorCode::DatabaseCorrupt);
        assert_damaged_reply(corrupt);

        // Other database codes, busy/lock states and non-SQLite errors must
        // never report a damaged store that could authorize replacement.
        let missing =
            rusqlite::Connection::open(dir.join("no-such-dir").join("store.db")).unwrap_err();
        let busy = with_code(notadb_error(&junk), rusqlite::ErrorCode::DatabaseBusy);
        let locked = with_code(notadb_error(&junk), rusqlite::ErrorCode::DatabaseLocked);
        let other_code = with_code(
            notadb_error(&junk),
            rusqlite::ErrorCode::ConstraintViolation,
        );
        for error in [
            missing,
            busy,
            locked,
            other_code,
            rusqlite::Error::QueryReturnedNoRows,
        ] {
            assert!(!is_damaged_store_error(&error));
            let failure = restore_here_read_failure(RestoreInventoryError::Sqlite(error));
            assert_eq!(failure, RestoreHereReadFailure::StoreFailure);
            let err = restore_here_failure_result(failure).unwrap_err();
            assert_eq!(err.code, "store_failure");
            assert!(!err.message.contains(&dir.to_string_lossy().to_string()));
        }

        let ownership = restore_here_failure_result(restore_here_read_failure(
            RestoreInventoryError::IndeterminateOwnership,
        ))
        .unwrap();
        assert_eq!(
            ownership,
            json!({"here_now":[],"refused":{"code":"here_unreadable"}})
        );

        std::fs::remove_dir_all(dir).unwrap();
    }
}
