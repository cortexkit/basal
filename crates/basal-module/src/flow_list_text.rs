//! What the `flow` tool's `list` text says beyond the structured reply of
//! `flow.list`: names, times, the templates and what others may write.

use super::*;
use basal_core::display::instance_title;
use basal_core::template_menu::{self, ListFacts, Offer, Writer};
use std::time::Duration;

/// The longest name in the line of automations that run well, in characters.
const NAME_CHARS: usize = 60;
/// The most of a reminder's note in the list, in characters.
const NOTE_CHARS: usize = 40;
/// How long the list waits for the names of other Fonsos.
const OWNER_NAMES_WAIT: Duration = Duration::from_secs(2);

#[derive(Default)]
pub(crate) struct FlowListText {
    /// The caller asked for certain ids, and gets everything about them.
    pub(crate) detailed: bool,
    /// What each flow is called. One without a name or title is left out.
    pub(crate) names: BTreeMap<String, String>,
    pub(crate) facts: BTreeMap<String, ListFacts>,
    /// What a flow with a single run is about, in the words of its note.
    pub(crate) notes: BTreeMap<String, String>,
    /// Why a flow that came with a move doesn't run yet.
    pub(crate) waiting: BTreeMap<String, String>,
    /// The template of each copy that Agent Coordination keeps and whose values
    /// the agent sets by instantiating that template.
    pub(crate) settable: BTreeMap<String, String>,
    /// The flows of others that may write to the caller.
    pub(crate) others: Vec<String>,
    pub(crate) offers: Vec<Offer>,
    /// The templates among the ids that the caller asked for.
    pub(crate) templates: Vec<String>,
}

/// What [`Module::op_list`] has already read for the text.
pub(super) struct ListRead {
    /// The display manifest, owner and values of each copy that has one.
    pub(super) displays: BTreeMap<String, (Arc<Manifest>, Option<String>, Value)>,
    pub(super) waiting: BTreeMap<String, String>,
    pub(super) settable: BTreeMap<String, String>,
}

impl Module {
    pub(super) fn flow_list_text(
        &self,
        caller: &Caller,
        entries: &[Value],
        read: ListRead,
        requested: Option<&[String]>,
        now: i64,
    ) -> Result<FlowListText, OpError> {
        let listed = json!(entries.iter().map(|e| &e["flow_id"]).collect::<Vec<_>>()).to_string();
        let agent = match caller {
            Caller::Agent { agent_id, .. } => Some(agent_id.as_str()),
            _ => None,
        };
        let (facts, offers, writers, templates) = self
            .rt
            .store()
            .read(|c| {
                let facts = template_menu::list_facts(c, &listed)?;
                Ok(match (requested, agent) {
                    (Some(ids), _) => {
                        let templates = phone_flows::described_templates(c, ids, now)?;
                        (facts, Vec::new(), Vec::new(), templates)
                    }
                    (None, Some(agent)) => (
                        facts,
                        template_menu::offers(c, now)?,
                        template_menu::writers_to(c, agent, now)?,
                        Vec::new(),
                    ),
                    (None, None) => (facts, Vec::new(), Vec::new(), Vec::new()),
                })
            })
            .map_err(|e| self.core_error(e))?;
        let detailed = requested.is_some();
        let mut names = BTreeMap::new();
        let mut notes = BTreeMap::new();
        let mut agent_names = BTreeMap::new();
        for (flow_id, facts) in &facts {
            let copy = read
                .displays
                .get(flow_id)
                .and_then(|(manifest, owner, bound)| {
                    copy_display::copy_name(
                        manifest,
                        bound,
                        owner.as_deref(),
                        &mut agent_names,
                        |id| self.agent_display_profile(id),
                    )
                })
                .map(|name| name.text);
            let short = || instance_title(facts.package.as_deref()?, &facts.values);
            let name = match copy {
                // A long name often starts with a long path. Its short form
                // keeps the end, which tells one file from another.
                Some(name) if !detailed && name.chars().count() > NAME_CHARS => {
                    Some(short().unwrap_or(name))
                }
                Some(name) => Some(name),
                None => short().or_else(|| facts.title.clone()),
            };
            let max = if detailed { usize::MAX } else { NAME_CHARS };
            if let Some(name) = name.and_then(|name| phone_flows::short_words(&name, max)) {
                if facts.once {
                    let note = facts.values["note"].as_str().unwrap_or(&name);
                    if let Some(note) = phone_flows::short_words(note, NOTE_CHARS) {
                        notes.insert(flow_id.clone(), note);
                    }
                }
                names.insert(flow_id.clone(), name);
            }
        }
        Ok(FlowListText {
            detailed,
            names,
            facts,
            notes,
            waiting: read.waiting,
            settable: read.settable,
            others: self.named_writers(writers),
            offers,
            templates,
        })
    }

    /// Each flow's title, with its owner's name if the registry says it in time.
    fn named_writers(&self, writers: Vec<Writer>) -> Vec<String> {
        let owners: BTreeSet<String> = writers
            .iter()
            .filter_map(|writer| writer.owner.clone())
            .filter(|owner| owner != "operator" && owner != LOCAL_AUTHOR)
            .collect();
        let names = if owners.is_empty() {
            BTreeMap::new()
        } else {
            self.owner_names(owners)
        };
        let mut lines: Vec<_> = writers
            .into_iter()
            .map(|writer| {
                let title = writer
                    .title
                    .and_then(|title| phone_flows::short_words(&title, NAME_CHARS))
                    .unwrap_or(writer.flow_id);
                match writer.owner.and_then(|owner| names.get(&owner)) {
                    Some(owner) => format!("{title} ({owner})"),
                    None => title,
                }
            })
            .collect();
        lines.sort();
        lines.dedup();
        lines
    }

    /// The names of `owners`, from one read of the agent registry. It is empty
    /// if the read fails or takes longer than [`OWNER_NAMES_WAIT`].
    fn owner_names(&self, owners: BTreeSet<String>) -> BTreeMap<String, String> {
        let catalog = self.catalog.clone();
        let (send, names) = std::sync::mpsc::channel();
        let started = std::thread::Builder::new()
            .name("flow-list-owners".into())
            .spawn(move || {
                let directory = catalog.agent_directory();
                let names: BTreeMap<_, _> = owners
                    .into_iter()
                    .filter_map(|id| {
                        let profile = match &directory {
                            Some(directory) => directory.profile(&id),
                            // A catalog without a directory answers from memory.
                            None => catalog.agent_profile(&id).ok().flatten(),
                        };
                        let name = profile?.name.filter(|name| !name.is_empty())?;
                        Some((id, name))
                    })
                    .collect();
                let _ = send.send(names);
            });
        if started.is_err() {
            return BTreeMap::new();
        }
        names.recv_timeout(OWNER_NAMES_WAIT).unwrap_or_default()
    }
}
