//! Pure checks of package grants for persona approval.

use std::collections::{BTreeMap, BTreeSet};

use basal_host::OpKind;
use serde::{Deserialize, Serialize};

use crate::manifest::{AUDIENCE_TARGET, Audience, DigestAction, Manifest, default_max_targets};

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
    let violation = |code| Err(BoundViolation { code });

    // Templates take precedence because their op names may not be concrete.
    if manifest.params.is_some() || manifest.template.is_some() {
        return violation("bound_template");
    }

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
    if manifest
        .destinations
        .as_ref()
        .is_some_and(|grants| !grants.is_empty())
    {
        return violation("bound_destinations");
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

#[derive(Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Growth {
    pub kind: String,
    pub item: String,
}

fn op_kind(kinds: &OpKinds, key: &(String, String)) -> Option<OpKind> {
    match kinds.get(key) {
        Some(OpObservation::Resolved { kind, .. }) => Some(*kind),
        Some(OpObservation::Unresolved) | None => None,
    }
}

/// Compare the two manifest versions and their independently observed op kinds.
pub fn persona_growth(
    prev: &Manifest,
    prev_kinds: Option<&OpKinds>,
    next: &Manifest,
    kinds: &OpKinds,
) -> Vec<Growth> {
    let mut growth = Vec::new();
    let mut add = |kind: &str, item: &str| {
        growth.push(Growth {
            kind: kind.into(),
            item: item.into(),
        });
    };

    let prev_ops: BTreeSet<_> = prev
        .ops
        .iter()
        .map(|op| (op.module.as_str(), op.op.as_str()))
        .collect();
    for op in &next.ops {
        if !prev_ops.contains(&(op.module.as_str(), op.op.as_str())) {
            add("op_added", &format!("{}.{}", op.module, op.op));
            continue;
        }
        let key = (op.module.clone(), op.op.clone());
        // Without baseline observations, a retained mutation may have been a query.
        if op_kind(kinds, &key) == Some(OpKind::Mutate)
            && prev_kinds.is_none_or(|prev| op_kind(prev, &key) == Some(OpKind::Query))
        {
            add("op_mutate", &format!("{}.{}", op.module, op.op));
        }
    }

    let prev_digest_targets: BTreeSet<_> = prev.digest_sinks().map(|sink| &sink.agent).collect();
    if next
        .digest_sinks()
        .any(|sink| !prev_digest_targets.contains(&sink.agent))
    {
        add("sink_added", "digest");
    }
    if next.wait_sink() && !prev.wait_sink() {
        add("sink_added", "wait");
    }
    let prev_rooms: BTreeSet<_> = prev.room_sinks().map(|sink| &sink.room_id).collect();
    if next
        .room_sinks()
        .any(|sink| !prev_rooms.contains(&sink.room_id))
    {
        add("sink_added", "room");
    }

    let prev_cap = prev.digest_sinks().map(|sink| sink.digest_max).max();
    let next_cap = next.digest_sinks().map(|sink| sink.digest_max).max();
    if let (Some(prev_cap), Some(next_cap)) = (prev_cap, next_cap)
        && next_cap > prev_cap
    {
        add(
            "digest_louder",
            match next_cap {
                DigestAction::Silent => "silent",
                DigestAction::Piggyback => "piggyback",
                DigestAction::Wake => "wake",
            },
        );
    }

    for (item, prev_len, next_len) in [
        ("board", prev.board.len(), next.board.len()),
        ("status", prev.status.len(), next.status.len()),
        ("board_read", prev.board_read.len(), next.board_read.len()),
    ] {
        if next_len > prev_len {
            add("target_added", item);
        }
    }

    growth.sort_unstable();
    growth
}

#[cfg(test)]
#[path = "persona_tests.rs"]
mod tests;
