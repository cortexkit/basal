//! Names for a run's existing Cerebellum tool, not new catalog routes.

use std::collections::BTreeMap;

use basal_host::{run_scope::CatalogRead, transport::Transport};
use basal_proto::MAX_NAME_BYTES;
use serde::Deserialize;
use serde_json::{Value, json};

use super::names::{Claim, group_claims};

pub(super) const TOOL: &str = "ability_use";
pub(super) const PROVIDER: &str = "cerebellum";

#[derive(Debug, Default)]
pub(super) struct AbilityNames(BTreeMap<String, Namespace>);

#[derive(Debug)]
struct Namespace {
    ability: String,
    actions: BTreeMap<String, String>,
}

impl AbilityNames {
    pub(super) fn operation(&self, name: &str) -> Option<(&str, &str)> {
        let (namespace, action) = name.split_once('.')?;
        let namespace = self.0.get(namespace)?;
        Some((&namespace.ability, namespace.actions.get(action)?))
    }

    pub(super) fn worker_names(&self) -> impl Iterator<Item = String> + '_ {
        self.0.iter().flat_map(|(name, namespace)| {
            // A trailing dot describes a namespace with no surviving actions
            // in the same list of names the worker already reads at startup.
            namespace
                .actions
                .is_empty()
                .then(|| format!("{name}."))
                .into_iter()
                .chain(
                    namespace
                        .actions
                        .keys()
                        .map(move |action| format!("{name}.{action}")),
                )
        })
    }
}

#[derive(Deserialize)]
struct Listed {
    abilities: Vec<Ability>,
}

#[derive(Deserialize)]
struct Ability {
    ability: String,
    namespace: Option<String>,
    operations: Vec<String>,
}

/// The provider's ability list as read for one run. `None` means it could not
/// be read, and the program then gets no ability names.
pub(super) struct List(Option<Listed>);

/// Reads the list without needing the run's tools, so that this can happen
/// while the providers are still answering with theirs.
pub(super) fn read(transport: &dyn Transport, read: &CatalogRead<'_>, agent_id: &str) -> List {
    let reply = transport.management_on_run_scope(
        read.scope,
        read.identity,
        PROVIDER,
        "ability_access.list",
        json!({"agent_id": agent_id}),
    );
    List(match reply {
        Ok(value) => serde_json::from_value::<Listed>(value)
            .inspect_err(|error| {
                tracing::debug!(%error, "could not decode the codemode ability list");
            })
            .ok(),
        Err(error) => {
            tracing::debug!(
                refusal = ?error.refusal_code(),
                transport = ?error.unknown_reason(),
                "could not read the codemode ability list"
            );
            None
        }
    })
}

impl List {
    /// The names a program may use, given which names its real tools have.
    pub(super) fn names(
        self,
        real_tool: impl Fn(&str) -> bool,
        warnings: &mut Vec<Value>,
    ) -> AbilityNames {
        self.0.map_or_else(AbilityNames::default, |listed| {
            build(listed, real_tool, warnings)
        })
    }
}

fn build(
    listed: Listed,
    real_tool: impl Fn(&str) -> bool,
    warnings: &mut Vec<Value>,
) -> AbilityNames {
    let mut claims = BTreeMap::<_, Vec<_>>::new();
    for row in listed.abilities {
        if let Some(namespace) = row.namespace {
            claims
                .entry(namespace)
                .or_default()
                .push((row.ability, row.operations));
        }
    }
    let mut names = AbilityNames::default();
    for (name, rows) in claims {
        let problem = match (real_tool(&name), rows.len() > 1) {
            (true, true) => {
                Some("it matches a tool in the run catalog and is claimed by multiple abilities")
            }
            (true, false) => Some("it matches a tool in the run catalog"),
            (false, true) => Some("it is claimed by multiple abilities"),
            _ if name.len() >= MAX_NAME_BYTES
                || !super::admission::valid_name(&name)
                || matches!(
                    name.as_str(),
                    "then" | "__proto__" | "constructor" | "prototype"
                ) =>
            {
                Some("it is not a usable namespace")
            }
            _ => None,
        };
        if let Some(reason) = problem {
            for (ability, _) in rows {
                warn(warnings, &ability, &name, reason);
            }
            continue;
        }
        let (ability, operations) = rows.into_iter().next().unwrap();
        let mut namespace = Namespace {
            ability,
            actions: BTreeMap::new(),
        };
        for (mapped, claim) in group_claims(operations) {
            let original = match claim {
                Claim::Unique(original) => original,
                Claim::Clash(originals) => {
                    warn(
                        warnings,
                        &namespace.ability,
                        &format!("{name}.{mapped}"),
                        &format!("operations {} map to the same name", originals.join(", ")),
                    );
                    continue;
                }
            };
            if !super::admission::valid_name(&mapped)
                || name.len() + 1 + mapped.len() > MAX_NAME_BYTES
            {
                warn(
                    warnings,
                    &namespace.ability,
                    &format!("{name}.{mapped}"),
                    "it is not a usable action name",
                );
            } else {
                namespace.actions.insert(mapped, original);
            }
        }
        names.0.insert(name, namespace);
    }
    names
}

fn warn(warnings: &mut Vec<Value>, ability: &str, name: &str, reason: &str) {
    warnings.push(json!({
        "code": "ability_name_unavailable", "ability": ability, "name": name, "reason": reason,
        "message": format!("Ability {ability} cannot use tools.{name}: {reason}."),
    }));
}
