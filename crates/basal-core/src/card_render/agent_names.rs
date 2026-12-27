//! The names an install card shows for the Fonsos that its manifest lists.
//!
//! A name is looked up only when a line of the card is written. What a flow may
//! do, and what an update changes, is worked out from the manifest's own ids, so
//! no name can hide a change.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::Value;

use super::{Author, structure::clean};

/// The agent registry's names by stable id. An agent without a name is kept, so
/// that another agent can't take its id as a name.
#[derive(Clone, Default)]
pub struct AgentNames(BTreeMap<String, Option<Name>>);

#[derive(Clone)]
struct Name {
    text: String,
    /// `text` reduced to what tells it apart from another name at a glance.
    look: String,
}

/// How the card's own phrases begin that stand where a name can stand, such as
/// "this Fonso" for `$self`.
const PHRASES: [&str; 7] = [
    "$",
    "this fonso",
    "a fonso",
    "any fonso",
    "every fonso",
    "one of these fonsos",
    "the room",
];
const WHOLE_PHRASES: [&str; 2] = ["you", "its owner"];

impl AgentNames {
    /// `entries` pairs each agent's stable id with its registered name.
    pub fn new(entries: impl IntoIterator<Item = (String, Option<String>)>) -> Self {
        let mut names = Self::default();
        for (id, name) in entries {
            names.add(id, name.as_deref());
        }
        names
    }

    /// The first name given for an id stays. A missing name never replaces one.
    fn add(&mut self, id: String, name: Option<&str>) {
        let known = self.0.entry(id).or_default();
        if known.is_none() {
            *known = name.and_then(|name| {
                let text = one_line(name);
                let look = look(&text);
                (!look.is_empty()).then_some(Name { text, look })
            });
        }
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
    /// The id follows a name that could be mistaken for another agent or for a
    /// phrase of the card, so two agents never have the same label.
    pub(super) fn label(&self, id: &str) -> String {
        let Some(name) = self.0.get(id).and_then(Option::as_ref) else {
            return id.to_owned();
        };
        if self.ambiguous(id, &name.look) {
            format!("{} ({id})", name.text)
        } else {
            name.text.clone()
        }
    }

    fn ambiguous(&self, id: &str, name: &str) -> bool {
        PHRASES.iter().any(|phrase| name.starts_with(phrase))
            || WHOLE_PHRASES.contains(&name)
            // The card puts these between a name and what follows it.
            || name.contains([',', ';'])
            || self.0.iter().any(|(other, other_name)| {
                let other_id = look(other);
                other != id
                    && (other_id == name
                        // The label of another agent whose own name is shared.
                        || name.ends_with(&format!("({other_id})"))
                        || other_name.as_ref().is_some_and(|other| other.look == name))
            })
    }
}

/// A registered name as one line of plain text.
pub(super) fn one_line(name: &str) -> String {
    clean(name, false)
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

/// Lower case and without characters that take no space on the screen.
fn look(name: &str) -> String {
    let unseen = |c: char| {
        matches!(
            c,
            '\u{ad}' | '\u{200b}'..='\u{200d}' | '\u{2060}' | '\u{feff}'
        )
    };
    let seen: String = name.chars().filter(|&c| !unseen(c)).collect();
    one_line(&seen).to_lowercase()
}

/// Adds to `ids` every agent that `manifest_json` lists by id, but not the `$`
/// placeholders. Text that isn't a manifest lists none.
pub fn collect_agent_ids(manifest_json: &str, ids: &mut BTreeSet<String>) {
    let Ok(manifest) = serde_json::from_str::<Value>(manifest_json) else {
        return;
    };
    let mut add = |agent: &Value| {
        if let Some(id) = agent.as_str().filter(|id| !id.starts_with('$')) {
            ids.insert(id.to_owned());
        }
    };
    if manifest["audience"]["kind"] == "agent" {
        add(&manifest["audience"]["id"]);
    }
    for list in ["sinks", "claims", "board"] {
        for grant in items(&manifest[list]) {
            add(&grant["agent"]);
            items(&grant["mentions"]).for_each(&mut add);
        }
    }
    for list in ["status", "board_read"] {
        items(&manifest[list]).for_each(&mut add);
    }
    items(&manifest["facts"]["targets"]).for_each(&mut add);
}

fn items(list: &Value) -> impl Iterator<Item = &Value> {
    list.as_array().into_iter().flatten()
}
