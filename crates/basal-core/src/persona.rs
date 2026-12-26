//! Pure checks of package grants for persona approval.

use std::collections::BTreeMap;

use basal_host::OpKind;
use serde::{Deserialize, Serialize};

pub use crate::grant_growth::Growth;
use crate::manifest::{AUDIENCE_TARGET, Audience, Manifest, default_max_targets};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Persona {
    pub id: String,
    pub digest: String,
    pub source: PersonaSource,
    #[serde(default, deserialize_with = "decode_title")]
    pub title: Option<String>,
}

fn decode_title<'de, D: serde::Deserializer<'de>>(de: D) -> Result<Option<String>, D::Error> {
    let title = String::deserialize(de)
        .map_err(|error| serde::de::Error::custom(format_args!("persona.title: {error}")))?;
    if !(1..=64).contains(&title.chars().count())
        || title.chars().any(char::is_control)
        || title.trim() != title
    {
        return Err(serde::de::Error::custom(
            "persona.title must be 1 to 64 characters with no control characters or leading or trailing whitespace",
        ));
    }
    Ok(Some(title))
}

#[derive(Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum PersonaSource {
    Module {
        module: String,
    },
    Catalog {
        catalog_install_id: String,
        publisher: String,
    },
    Person {},
    Agent {
        agent_id: String,
    },
}

#[derive(Debug, Serialize)]
pub struct PersonaStatus {
    pub approved: bool,
    pub reason: Option<String>,
    pub grew: Vec<Growth>,
    pub card: &'static str,
}

impl Default for PersonaStatus {
    fn default() -> Self {
        Self {
            approved: false,
            reason: None,
            grew: Vec::new(),
            card: "none",
        }
    }
}

/// Observations keyed by the structured (module, op) grant, not a dotted name.
pub type OpKinds = BTreeMap<(String, String), OpObservation>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpObservation {
    Unresolved,
    Resolved { kind: OpKind, model_tool: bool },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BoundViolation {
    pub code: &'static str,
}

/// Check the bound using only the supplied manifest and op observations.
pub fn persona_bound(manifest: &Manifest, kinds: &OpKinds) -> Result<(), BoundViolation> {
    // Defaulted schedule settings change when a copy runs, not what it may
    // do. Every other template may need a value or bind its grants per copy.
    if (manifest.params.is_some() || manifest.template.is_some())
        && !crate::templates::ensure_template_eligible(manifest)
    {
        return Err(BoundViolation {
            code: "bound_template",
        });
    }
    persona_grants_bound(manifest, kinds)
}

/// Check self-only grants independently of whether ensure can resolve template settings.
pub(crate) fn persona_grants_bound(
    manifest: &Manifest,
    kinds: &OpKinds,
) -> Result<(), BoundViolation> {
    let violation = |code| Err(BoundViolation { code });
    let mut has_model_tool = false;
    for op in &manifest.ops {
        match kinds.get(&(op.module.clone(), op.op.clone())) {
            Some(OpObservation::Resolved { model_tool, .. }) => has_model_tool |= *model_tool,
            Some(OpObservation::Unresolved) | None => return violation("bound_op_unresolved"),
        }
    }
    if has_model_tool {
        return violation("bound_op_model_tool");
    }
    if manifest.model_cost_usd.is_some() {
        return violation("bound_model_cost");
    }
    if manifest.ops.iter().any(|op| op.for_target.is_some()) {
        return violation("bound_op_for_target");
    }
    if manifest
        .net
        .as_ref()
        .is_some_and(|net| !net.fetch.is_empty())
    {
        return violation("bound_net");
    }
    if manifest.fs.as_ref().is_some_and(|fs| !fs.write.is_empty()) {
        return violation("bound_fs_write");
    }
    if manifest.fs.as_ref().is_some_and(|fs| !fs.read.is_empty())
        || manifest
            .git
            .as_ref()
            .is_some_and(|git| !git.read.is_empty())
    {
        return violation("bound_fs_read");
    }
    if !manifest.private_content_providers.is_empty() {
        return violation("bound_private_content_providers");
    }
    if !manifest.claims.is_empty() {
        return violation("bound_claims");
    }
    let own_agent_audience =
        matches!(&manifest.audience, Some(Audience::Agent { id }) if id == "$self");
    let is_self_target =
        |agent: &str| agent == "$self" || (own_agent_audience && agent == AUDIENCE_TARGET);
    if manifest.facts.as_ref().is_some_and(|facts| {
        !facts.targets.is_empty()
            && (facts.text || facts.targets.iter().any(|agent| !is_self_target(agent)))
    }) {
        return violation("bound_facts");
    }
    if manifest.room_sinks().next().is_some() {
        return violation("bound_sink_room");
    }
    if manifest
        .digest_sinks()
        .any(|sink| !is_self_target(&sink.agent))
    {
        return violation("bound_sink_target");
    }
    if manifest.digest_sinks().any(|sink| sink.break_through) {
        return violation("bound_break_through");
    }
    if manifest
        .board
        .iter()
        .any(|grant| !is_self_target(&grant.agent))
    {
        return violation("bound_board_target");
    }
    if manifest.status.iter().any(|agent| !is_self_target(agent)) {
        return violation("bound_status_target");
    }
    if manifest
        .board_read
        .iter()
        .any(|agent| !is_self_target(agent))
    {
        return violation("bound_board_read_target");
    }
    if manifest.audience.is_some() && !own_agent_audience {
        return violation("bound_audience");
    }
    if manifest.max_targets != default_max_targets() {
        return violation("bound_max_targets");
    }
    Ok(())
}

/// What the person's approval of a Catalog installation covers for one copy:
/// grants within [`persona_grants_bound`], and no change outside Agent
/// Coordination. A copy with any other op that changes something needs a card
/// of its own, as one that reaches a website or a file does.
pub(crate) fn catalog_install_bound(
    manifest: &Manifest,
    kinds: &OpKinds,
) -> Result<(), BoundViolation> {
    persona_grants_bound(manifest, kinds)?;
    let acts_elsewhere = manifest.ops.iter().any(|op| {
        op.module != basal_host::core_identity::CORE_MODULE
            && matches!(
                kinds.get(&(op.module.clone(), op.op.clone())),
                Some(OpObservation::Resolved {
                    kind: OpKind::Mutate,
                    ..
                })
            )
    });
    if acts_elsewhere {
        return Err(BoundViolation {
            code: "bound_op_mutates",
        });
    }
    Ok(())
}

#[cfg(test)]
#[path = "persona_tests.rs"]
mod tests;
