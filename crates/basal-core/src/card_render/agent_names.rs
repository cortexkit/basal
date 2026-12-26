//! The names an install card shows for the Fonsos that its manifest lists.
//!
//! Only the manifest members that hold an agent's id are read or replaced, and
//! only on a copy that is used for the card's display text. The manifest bytes
//! on the card, the code hash and every id beside them stay as installed.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::Value;

use super::{Author, structure::clean};

/// The agent registry's names by stable id. An agent without a name is kept, so
/// that another agent can't take its id as a name.
#[derive(Clone, Default)]
pub struct AgentNames(BTreeMap<String, Option<String>>);

impl AgentNames {
    /// `entries` pairs each agent's stable id with its registered name.
    pub fn new(entries: impl IntoIterator<Item = (String, Option<String>)>) -> Self {
        let mut names = Self::default();
        for (id, name) in entries {
            names.add(id, name.as_deref());
        }
        names
    }

    fn add(&mut self, id: String, name: Option<&str>) {
        let name = name.map(one_line).filter(|name| !name.is_empty());
        self.0.entry(id).or_insert(name);
    }

    /// Adds the author, whose name was verified when the card was requested, and
    /// the ids that the card's `manifests` list. An unknown id listed there can
    /// read like the name of another agent, and the two have to look different.
    pub(super) fn for_card<'a>(
        &self,
        author: Author<'_>,
        manifests: impl Iterator<Item = &'a str>,
    ) -> Self {
        let mut names = self.clone();
        if let Some((id, name)) = author.agent() {
            names.add(id.to_owned(), Some(name));
        }
        let mut listed = BTreeSet::new();
        for manifest in manifests {
            collect_agent_ids(manifest, &mut listed);
        }
        for id in listed {
            names.add(id, None);
        }
        names
    }

    /// The registered name of the agent with exactly this id, or else the id.
    /// The id follows a name that could mean another agent too, or that looks
    /// like one of the manifest's `$` placeholders.
    pub(super) fn label(&self, id: &str) -> String {
        let Some(name) = self.0.get(id).and_then(Option::as_ref) else {
            return id.to_owned();
        };
        let shared = name.starts_with('$')
            || self.0.iter().any(|(other, other_name)| {
                other != id && (other == name || other_name.as_ref() == Some(name))
            });
        if shared {
            format!("{name} ({id})")
        } else {
            name.clone()
        }
    }

    /// A copy of `manifest` for display, with each agent's label in place of its
    /// id. `$self` and `$audience` keep their meaning.
    pub(super) fn label_agents(&self, manifest: &Value) -> Value {
        let mut shown = manifest.clone();
        for_each_agent(&mut shown, &mut |id| *id = self.label(id));
        shown
    }
}

/// A registered name as one line of plain text.
pub(super) fn one_line(name: &str) -> String {
    clean(name, false)
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

/// Adds to `ids` every agent that `manifest_json` lists by id. Text that isn't
/// a manifest lists none.
pub fn collect_agent_ids(manifest_json: &str, ids: &mut BTreeSet<String>) {
    if let Ok(mut manifest) = serde_json::from_str(manifest_json) {
        for_each_agent(&mut manifest, &mut |id| {
            ids.insert(id.clone());
        });
    }
}

/// Visits every agent id in the manifest members that hold one, but not the
/// `$` placeholders there.
fn for_each_agent(manifest: &mut Value, visit: &mut impl FnMut(&mut String)) {
    let mut visit = |agent: Option<&mut Value>| {
        if let Some(Value::String(id)) = agent
            && !id.starts_with('$')
        {
            visit(id);
        }
    };
    if manifest["audience"]["kind"] == "agent" {
        visit(manifest.pointer_mut("/audience/id"));
    }
    for list in ["/sinks", "/claims", "/board"] {
        for grant in items(manifest.pointer_mut(list)) {
            visit(grant.get_mut("agent"));
            for agent in items(grant.get_mut("mentions")) {
                visit(Some(agent));
            }
        }
    }
    for list in ["/status", "/board_read", "/facts/targets"] {
        for agent in items(manifest.pointer_mut(list)) {
            visit(Some(agent));
        }
    }
}

fn items(list: Option<&mut Value>) -> impl Iterator<Item = &mut Value> {
    list.and_then(Value::as_array_mut).into_iter().flatten()
}
