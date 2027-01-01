//! Consent presentation for immutable flow and package versions. Filing owns
//! the attempt, route and storage; rendering does not read or write either.

mod agent_names;
mod fact_text;
mod facts;
mod flow_view;
mod growth;
mod structure;
mod templates;
mod words;

pub use agent_names::{AgentNames, collect_agent_ids};
use basal_host::Catalog;
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::dry_run_text::DryRunText;
use crate::ids::{code_hash, hex};
use crate::manifest::{MAX_CHANGES_BYTES, ManifestError};

pub const CARD_TEXT: &str = "consent-card-text/v1";
pub const CARD_EXPLANATIONS: &str = "consent-card-explanations/v1";
const NO_EXPIRY: &str = "consent-no-expiry/v1";
pub const APPROVAL_EXPIRY_MS: i64 = 24 * 60 * 60 * 1000;

#[derive(Debug)]
pub struct RenderError {
    pub code: &'static str,
    pub message: String,
}

impl std::fmt::Display for RenderError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for RenderError {}

impl RenderError {
    fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}

#[derive(Clone, Copy)]
pub struct Version<'a> {
    /// Exact bytes of the version already validated and recorded by intake.
    pub manifest_json: &'a str,
    pub script: &'a str,
}

/// Read the previous approval and existence of older versions from the same
/// store snapshot. A declined or pending version still makes this an update,
/// but is not a baseline for the comparison.
#[derive(Default)]
pub struct History<'a> {
    pub has_earlier_version: bool,
    pub approved: Option<Version<'a>>,
}

/// Unlike the comparison baseline, this lookup deliberately ignores state.
pub fn earlier_flow_version(conn: &Connection, id: &str, version: u32) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM installs WHERE flow_id=?1 AND version<?2)",
        params![id, version],
        |row| row.get(0),
    )
}

pub fn earlier_package_version(
    conn: &Connection,
    id: &str,
    version: u32,
) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM package_versions WHERE package=?1 AND version<?2)",
        params![id, version],
        |row| row.get(0),
    )
}

pub struct CardInput<'a> {
    pub version: Version<'a>,
    pub history: History<'a>,
    pub attempt: u32,
    pub install_id: &'a str,
    /// The actual provider selected by the filer, not a capability from an
    /// arbitrary module in the catalog.
    pub provider: &'a str,
    pub catalog: &'a [Value],
}

#[derive(Clone, Copy)]
pub enum Author<'a> {
    Operator,
    Local,
    Scope {
        reference: &'a str,
        /// The agent the daemon stamped on the caller's route, never an id
        /// taken from the request.
        agent_id: &'a str,
        verified_name: &'a str,
    },
    /// The agent that wrote a flow which came with it from another computer.
    /// Basal asks by itself then, so there is no route and no scope to name.
    Moved {
        agent_id: &'a str,
        name: &'a str,
    },
    /// The saved author of a restored automation the operator asks to Resume.
    Restored {
        agent_id: &'a str,
        name: &'a str,
    },
}

impl<'a> Author<'a> {
    /// The author without the agent's id beside a scope, as the local card
    /// record keeps it.
    pub fn wire(self) -> Value {
        match self {
            Self::Operator => json!({"operator":true}),
            Self::Local => json!({"local":true}),
            Self::Scope { reference, .. } => json!({"scope":reference}),
            Self::Moved { agent_id, .. } | Self::Restored { agent_id, .. } => {
                json!({"agent_id":agent_id})
            }
        }
    }

    /// The id and name of the agent that wrote the flow, if an agent did.
    fn agent(self) -> Option<(&'a str, &'a str)> {
        match self {
            Self::Operator | Self::Local => None,
            Self::Scope {
                agent_id,
                verified_name: name,
                ..
            }
            | Self::Moved { agent_id, name }
            | Self::Restored { agent_id, name } => Some((agent_id, name)),
        }
    }

    pub fn agent_id(self) -> Option<&'a str> {
        self.agent().map(|(id, _)| id)
    }

    /// The author as `flow_install.author` carries it. An app uses
    /// `agent_id` to place the card in that agent's chat and show its name and
    /// picture, because two agents can share a name. The id decides nothing:
    /// no approval, grant or ownership check may rest on it.
    fn on_card(self) -> Value {
        let mut author = self.wire();
        if let Self::Scope { agent_id, .. } = self {
            author["agent_id"] = json!(agent_id);
        }
        author
    }
}

/// Secret statements and grants already checked by the filer against this
/// attempt. Their bytes must be passed on without re-encoding.
#[derive(Serialize)]
pub struct SecretStatement<'a> {
    pub request_id: &'a str,
    #[serde(flatten)]
    pub carried: &'a basal_host::consent::CarriedApproval,
}

pub struct FlowDetails<'a> {
    pub author: Author<'a>,
    /// The operator removed this flow, and approving the card undoes that.
    pub removed_before: bool,
    /// The version came with its agent from another computer, where it ran.
    pub came_along: bool,
    pub session_ref: Option<&'a str>,
    /// Registered names for the agents that the manifest lists by id. The author
    /// needs no entry. An agent without one is shown by its id. The card of a
    /// catalog copy doesn't use them.
    pub agent_names: &'a AgentNames,
    pub audience_name: Option<&'a str>,
    pub workspace_name_error: Option<&'a str>,
    pub room_titles: &'a [&'a str],
    pub deferred_digest_agents: &'a [&'a str],
    /// Intake validation warnings, in provider `{code, detail}` form.
    pub warnings: &'a Value,
    pub dry_run_summary: &'a Value,
    pub dry_run_text: Option<&'a DryRunText>,
    pub secrets: &'a [SecretStatement<'a>],
}

#[derive(Serialize)]
struct Fact {
    label: String,
    value: String,
}

#[derive(Serialize)]
struct Preview {
    label: &'static str,
    text: String,
}

#[derive(Serialize)]
struct Comparison {
    against: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    note: Option<String>,
    rows: Vec<ComparisonRow>,
}

#[derive(Serialize)]
struct ComparisonRow {
    label: String,
    change: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    before: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    after: Option<String>,
}

#[derive(Serialize)]
struct Capabilities {
    rows: Vec<Fact>,
}

#[derive(Default, Serialize)]
struct Presentation {
    title: String,
    prompt: String,
    facts: Vec<Fact>,
    #[serde(skip_serializing_if = "Option::is_none")]
    explanation: Option<Preview>,
    #[serde(skip_serializing_if = "Option::is_none")]
    changes: Option<Preview>,
    #[serde(skip_serializing_if = "Option::is_none")]
    warnings: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    comparison: Option<Comparison>,
    #[serde(skip_serializing_if = "Option::is_none")]
    capabilities: Option<Capabilities>,
}

/// Returns the complete parameters for `consent.request`, not its RPC envelope.
pub fn flow(input: &CardInput<'_>, details: &FlowDetails<'_>) -> Result<Value, RenderError> {
    render(input, Some(details), None)
}

/// Says first on a finished card why the approval settings didn't waive it.
/// `policy_facts` are the `{label, value}` pairs that the install recorded.
pub fn add_policy_reasons(params: &mut Value, policy_facts: &[Value]) {
    let reasons: Vec<_> = policy_facts
        .iter()
        .filter_map(|fact| fact["value"].as_str())
        .collect();
    if let Some(why) = structure::asked_because(&reasons) {
        let mut warnings: Vec<String> = params["warnings"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|warning| warning.as_str().map(str::to_owned))
            .collect();
        structure::lead_warnings(&mut warnings, why);
        params["warnings"] = json!(warnings);
    }
}

/// A copy has its own consent subject but keeps the catalog manifest and hash.
pub fn catalog_copy(
    input: &CardInput<'_>,
    details: &FlowDetails<'_>,
    flow_id: &str,
    agent_name: &str,
) -> Result<Value, RenderError> {
    render(input, Some(details), Some((flow_id, agent_name)))
}

/// Packages and templates use the same package approval card.
pub fn package(input: &CardInput<'_>) -> Result<Value, RenderError> {
    render(input, None, None)
}

/// The most characters Entorhinal takes in a growth entry's `text`.
const GROWTH_TEXT_MAX_CHARS: usize = 200;

/// The provider's own words for a grant that an update adds or widens, or
/// `None` for a kind that isn't about one operation. `item` is `<module>.<op>`;
/// a module that each copy chooses (`$params.<name>`) has no words yet.
pub fn growth_text(kind: &str, item: &str, catalog: &[Value]) -> Option<String> {
    if !matches!(
        kind,
        "op_added" | "op_mutate" | "op_model_spend" | "delegate_added"
    ) || item.starts_with('$')
    {
        return None;
    }
    let (module, op) = item.split_once('.')?;
    words::operation_text(catalog, module, op, GROWTH_TEXT_MAX_CHARS)
}

/// Basal's words for a template change. Unlike operation text, this is a full
/// sentence about the comparison, not a quotation from the provider.
pub fn template_growth_text(change: &crate::persona::Growth) -> Option<String> {
    growth::template_sentences(&change.template_details, false).map(|(text, _)| text)
}

/// English wording and translatable phrases for the same template changes.
/// The phrase list can describe changes that did not fit in the English text.
pub fn template_growth_text_and_words(
    change: &crate::persona::Growth,
) -> Option<(String, Vec<cortexkit_causes::Phrase>)> {
    growth::template_sentences(&change.template_details, true)
}

/// The fact on the card for a copy's update that names one new permission.
pub fn growth_fact(change: &crate::persona::Growth, catalog: &[Value]) -> Value {
    let value = template_growth_text(change)
        .unwrap_or_else(|| growth::sentence(&change.kind, &change.item, catalog));
    json!({"label":"Permissions","value":value})
}

/// Typed grant facts for the compact catalog install review. This reads the
/// same validated manifest bytes and daemon catalog as the structured card.
pub fn catalog_install_flow_view(
    version: Version<'_>,
    catalog: &[Value],
) -> Result<Value, RenderError> {
    let (_, manifest) = stored_manifest(version.manifest_json)?;
    Ok(flow_view::render(&manifest, version.script, catalog))
}

/// Typed flow facts whose source member names the exact bytes already read
/// from the package, without copying those bytes into the review.
pub fn catalog_install_flow_view_v2(
    version: Version<'_>,
    member: &str,
    catalog: &[Value],
) -> Result<Value, RenderError> {
    let (_, manifest) = stored_manifest(version.manifest_json)?;
    Ok(flow_view::render_v2(
        &manifest,
        version.script,
        member,
        catalog,
    ))
}

/// A catalog install review presents bytes without approving any runnable copy.
pub fn catalog_install_section(
    version: Version<'_>,
    history: History<'_>,
    catalog: &[Value],
) -> Result<String, RenderError> {
    let Prepared { presentation, .. } = prepare(version, &history, catalog, None, None, true)?;
    Ok(render_catalog_install_section(
        presentation,
        Some(version.script),
    ))
}

/// The compact review keeps the established card copy but carries source and
/// update comparisons as typed values instead of duplicating script text.
pub fn catalog_install_compact_review(
    version: Version<'_>,
    history: History<'_>,
    catalog: &[Value],
) -> Result<(String, Option<Value>), RenderError> {
    let from_version = history
        .approved
        .as_ref()
        .map(|previous| stored_manifest(previous.manifest_json))
        .transpose()?
        .map(|(previous, _)| previous.version);
    let Prepared {
        raw, presentation, ..
    } = prepare(version, &history, catalog, None, None, true)?;
    let update = from_version.map(|from_version| {
        let rows = presentation
            .comparison
            .as_ref()
            .map_or_else(Vec::new, |comparison| {
                comparison
                    .rows
                    .iter()
                    .map(|row| {
                        json!({
                            "change":row.change,
                            "label":row.label,
                            "before":row.before.as_deref(),
                            "after":row.after.as_deref(),
                        })
                    })
                    .collect::<Vec<_>>()
            });
        json!({
            "from_version":from_version,
            "changes":raw["changes"].as_str(),
            "rows":rows,
        })
    });
    Ok((render_catalog_install_section(presentation, None), update))
}

fn render_catalog_install_section(presentation: Presentation, script: Option<&str>) -> String {
    let mut lines = vec![presentation.title, presentation.prompt];
    let fact_line = |fact: Fact| format!("{}: {}", fact.label, fact.value);
    lines.extend(presentation.facts.into_iter().map(fact_line));
    for preview in [presentation.explanation, presentation.changes]
        .into_iter()
        .flatten()
    {
        lines.push(format!("{}: {}", preview.label, preview.text));
    }
    lines.extend(presentation.warnings.into_iter().flatten());
    if let Some(capabilities) = presentation.capabilities {
        lines.extend(capabilities.rows.into_iter().map(fact_line));
    }
    if let Some(comparison) = presentation.comparison {
        lines.push(comparison.against);
        for row in comparison.rows {
            let change = match (row.before, row.after) {
                (Some(before), Some(after)) => format!("{before} → {after}"),
                (Some(before), None) => format!("− {before}"),
                (None, Some(after)) => format!("+ {after}"),
                (None, None) => row.change,
            };
            lines.push(format!("{}: {change}", row.label));
        }
    }
    if let Some(script) = script {
        // A backtick run in the source must not close the card's Markdown fence.
        let fence = "`".repeat(
            script
                .as_bytes()
                .split(|&byte| byte != b'`')
                .map(<[u8]>::len)
                .max()
                .map_or(3, |len| (len + 1).max(3)),
        );
        let newline = if script.ends_with('\n') { "" } else { "\n" };
        lines.push(format!(
            "Source (JavaScript)\n{fence}javascript\n{script}{newline}{fence}"
        ));
    }
    lines.join("\n")
}

/// Match a capability only on the selected provider's daemon catalog entry.
pub fn provider_advertises(catalog: &[Value], provider: &str, capability: &str) -> bool {
    catalog.iter().any(|entry| {
        entry["module_id"].as_str() == Some(provider)
            && entry
                .pointer("/capabilities/provides")
                .and_then(Value::as_array)
                .is_some_and(|caps| caps.iter().any(|cap| cap.as_str() == Some(capability)))
    })
}

/// The member of a daemon catalog entry, added by `add_dynamic_tools`, that
/// holds the `flow`-preset rows of plugin tools the provider serves without
/// declaring them. Only basal's own card renderer reads it.
const DYNAMIC_TOOLS: &str = "basal_flow_preset_tools";

/// Adds to `catalog`, the daemon catalog a card renders against, the
/// `flow`-preset row of each plugin tool `manifest_json` lists that its
/// provider serves without declaring it, so the card can say what the tool
/// reads with the provider's own access line. Only providers declaring
/// `tool-catalog-dynamic/v1` are asked. A row that can't be read is left
/// out; the card then shows the op as one whose effect it doesn't know.
pub fn add_dynamic_tools(catalog: &mut [Value], manifest_json: &str, reader: &dyn Catalog) {
    let Ok(manifest) = serde_json::from_str::<Value>(manifest_json) else {
        return;
    };
    for grant in manifest["ops"].as_array().into_iter().flatten() {
        let (Some(module), Some(op)) = (grant["module"].as_str(), grant["op"].as_str()) else {
            continue;
        };
        let Some(entry) = catalog
            .iter_mut()
            .find(|entry| entry["module_id"].as_str() == Some(module))
        else {
            continue;
        };
        let Ok(Some(row)) = reader.dynamic_flow_tool(module, op) else {
            continue;
        };
        let Some(entry) = entry.as_object_mut() else {
            continue;
        };
        let rows = entry
            .entry(DYNAMIC_TOOLS)
            .or_insert_with(|| Value::Array(Vec::new()));
        if let Some(rows) = rows.as_array_mut()
            && !rows.iter().any(|known| known["name"].as_str() == Some(op))
        {
            rows.push(row);
        }
    }
}

#[derive(Deserialize)]
struct Identity {
    id: String,
    version: u32,
    #[serde(default = "first_epoch")]
    state_epoch: u32,
}

fn first_epoch() -> u32 {
    1
}

fn stored_manifest(text: &str) -> Result<(Identity, Value), RenderError> {
    // Existing versions can use old manifest shapes. The renderer needs their
    // exact bytes and identity, not a second intake decision.
    let invalid = |error: serde_json::Error| {
        RenderError::new("elicitation_invalid_request", error.to_string())
    };
    let raw = serde_json::from_str(text).map_err(invalid)?;
    let identity = Identity::deserialize(&raw).map_err(invalid)?;
    Ok((identity, raw))
}

fn check_text(raw: &Value, update: bool) -> Result<(), RenderError> {
    if update
        && let Some(note) = raw["changes"].as_str()
        && note.len() > MAX_CHANGES_BYTES
    {
        return Err(RenderError::new(
            "approval_text_too_long",
            ManifestError::ApprovalTextTooLong {
                field: "changes",
                bytes: note.len(),
                cap: MAX_CHANGES_BYTES,
            }
            .to_string(),
        ));
    }
    Ok(())
}

struct Prepared {
    manifest: Identity,
    raw: Value,
    hash: String,
    presentation: Presentation,
}

fn prepare(
    version: Version<'_>,
    history: &History<'_>,
    catalog: &[Value],
    flow: Option<&FlowDetails<'_>>,
    // Only the card of an ordinary flow names agents. The other cards and
    // reviews show the ids that their manifest lists.
    names: Option<&AgentNames>,
    catalog_install: bool,
) -> Result<Prepared, RenderError> {
    let catalog_self_audience = catalog_install.then_some("the Fonso it's installed for");
    let (manifest, raw) = stored_manifest(version.manifest_json)?;
    let prior = history
        .approved
        .as_ref()
        .map(|version| stored_manifest(version.manifest_json))
        .transpose()?;
    let update = history.has_earlier_version || prior.is_some();
    check_text(&raw, update)?;

    let hash = hex(&code_hash(version.script, version.manifest_json));
    let explanation = raw["explanation"]
        .as_str()
        .filter(|text| !text.is_empty())
        .or_else(|| raw["purpose"].as_str().filter(|text| !text.is_empty()));
    let ordinary_flow = names.is_some();
    let ids_only = AgentNames::default();
    let labels = names.unwrap_or(&ids_only);
    let mut presentation = Presentation {
        facts: facts::manifest_facts(
            &raw,
            &hash,
            flow,
            ordinary_flow,
            labels,
            catalog_self_audience,
        )?,
        explanation: explanation.map(|text| Preview {
            label: "What it does",
            text: text.into(),
        }),
        ..Presentation::default()
    };
    structure::attach(
        &mut presentation,
        &raw,
        version.script,
        update,
        prior
            .as_ref()
            .zip(history.approved.as_ref())
            .map(|((_, raw), version)| (raw, version.script)),
        catalog,
        names.map(|names| (names, flow.and_then(|flow| flow.author.agent_id()))),
    );
    if catalog_install
        && let (Some(comparison), Some((prior, _))) = (&mut presentation.comparison, &prior)
    {
        comparison.against = format!(
            "Updates version {}, installed on your computers",
            prior.version
        );
    }

    let mut lead = |why: &str| {
        let warnings = presentation.warnings.get_or_insert_default();
        structure::lead_warnings(warnings, why.into());
    };
    // The last one added stands first.
    let open = flow.map_or_else(Vec::new, |details| {
        fact_text::open_warnings(details.warnings)
    });
    open.iter().rev().for_each(|why| lead(why));
    if flow.is_some_and(|details| details.came_along) {
        lead("This automation ran on another computer. Approving it lets it run here too.");
    }
    if flow.is_some_and(|details| details.removed_before) {
        lead("You removed this automation. Approving it lets it run again.");
    }

    let reset = prior
        .as_ref()
        .is_some_and(|(prior, _)| prior.state_epoch != manifest.state_epoch);
    if let Some(flow) = flow {
        facts::observed(&mut presentation.facts, flow, ordinary_flow);
        if reset {
            facts::reset(&mut presentation.facts, raw["template"].is_object());
        }
        let agents = flow
            .deferred_digest_agents
            .iter()
            .map(|id| labels.label(id));
        facts::delivery(&mut presentation.facts, agents);
    } else {
        if !catalog_install && let Some((_, prior)) = &prior {
            presentation.facts.extend(
                crate::grant_growth::template_growth(prior.into(), (&raw).into())
                    .filter_map(|change| template_growth_text(&change))
                    .map(|value| Fact {
                        label: "Permissions".into(),
                        value,
                    }),
            );
        }
        if reset {
            facts::reset(&mut presentation.facts, true);
        }
        if catalog_install && raw["params"].is_object() {
            presentation.facts.push(Fact {
                label: "Runs as".into(),
                value: "Fonsos can start copies of this template for themselves.".into(),
            });
        } else {
            facts::package_runs_as(&mut presentation.facts, catalog_install);
        }
    }
    Ok(Prepared {
        manifest,
        raw,
        hash,
        presentation,
    })
}

fn render(
    input: &CardInput<'_>,
    flow: Option<&FlowDetails<'_>>,
    copy: Option<(&str, &str)>,
) -> Result<Value, RenderError> {
    let version = input.version;
    let names = flow.filter(|_| copy.is_none()).map(|details| {
        let manifests = [Some(version), input.history.approved]
            .into_iter()
            .flatten()
            .map(|version| version.manifest_json);
        details.agent_names.for_card(details.author, manifests)
    });
    let Prepared {
        manifest,
        raw,
        hash,
        mut presentation,
    } = prepare(
        version,
        &input.history,
        input.catalog,
        flow,
        names.as_ref(),
        false,
    )?;
    let id = copy.map_or(manifest.id.as_str(), |(id, _)| id);
    if let Some((_, name)) = copy {
        presentation.facts.push(Fact {
            label: "Runs as".into(),
            value: name.into(),
        });
    }
    let number = manifest.version;
    let mut card = json!({"version":number,"code_hash":hash,"script":version.script,"manifest_json":version.manifest_json});
    let mut binding = json!({"version":number,"code_hash":hash,"attempt":input.attempt});
    let (kind, target, dedup_key, approve, decline) = if let Some(flow) = flow {
        binding["flow_id"] = json!(id);
        card["flow_id"] = json!(id);
        card["author"] = flow.author.on_card();
        card["placement"] = raw["placement"].clone();
        if let Some(nanos) = fact_text::model_cost_nanousd(raw.pointer("/model_cost_usd/per_run")) {
            card["model_cost_nanousd"] = json!(nanos);
        }
        card["warnings"] = flow.warnings.clone();
        card["dry_run_summary"] = flow.dry_run_summary.clone();
        if !flow.secrets.is_empty() {
            card["flow_identity"] = json!({"flow_id":id,"version":number,"code_hash":hash,"install_id":input.install_id});
            card["secrets"] = json!(flow.secrets);
        }
        (
            "flow_install",
            "flow",
            format!("flow_install:{id}:{number}:{}:{hash}", input.attempt),
            "approve",
            "decline",
        )
    } else {
        binding["package"] = json!(id);
        card["package"] = json!(id);
        // Cingulate deduplicates pending cards only, scoped to the filing
        // module. A card withdrawn by prefrontal cannot match basal's key.
        // The binding still identifies this exact attempt.
        (
            "package",
            "package",
            format!("package:{id}:{number}:{hash}"),
            "allow",
            "deny",
        )
    };

    let advertised = |capability| provider_advertises(input.catalog, input.provider, capability);
    if !advertised(CARD_EXPLANATIONS) {
        presentation.explanation = None;
        presentation.changes = None;
    }
    let mut params = json!(presentation);
    params[kind] = card;
    params["kind"] = json!(kind);
    params["options"] = json!([
        {"id":approve,"label":"Approve","effect":"grant"},
        {"id":decline,"label":"Decline","effect":"decline"},
    ]);
    params["default"] = json!(decline);
    params["urgency"] = json!("normal");
    params["on_expiry"] = json!("deny");
    params["late_execution"] = json!("notify_only");
    params["material_damage"] = json!(flow.is_none());
    params["args_digest"] = json!(hash);
    params["dedup_key"] = json!(dedup_key);
    params["binding"] = binding;
    params["target"] = json!({"kind":target,"label":format!("{id} v{number}")});
    if !flow.is_some_and(|details| !details.secrets.is_empty())
        && !(input.provider == "cingulate" && advertised(NO_EXPIRY))
    {
        params["expires_in_ms"] = json!(APPROVAL_EXPIRY_MS);
    }
    if let Some(session) = flow.and_then(|details| details.session_ref) {
        params["session_ref"] = json!(session);
    }
    if advertised(CARD_TEXT) {
        params["source"] = json!({"language":"javascript","text":version.script});
        if let Some(text) = flow.and_then(|details| details.dry_run_text) {
            params["dry_run_text"] = json!(text);
        }
    }
    Ok(params)
}

#[cfg(test)]
mod tests;
