//! Names for a run's existing Cerebellum tool, not new catalog routes.

use std::collections::BTreeMap;

use basal_host::{run_scope::CatalogRead, transport::Transport};
use basal_proto::MAX_NAME_BYTES;
use serde::Deserialize;
use serde_json::{Value, json};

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

pub(super) fn discover(
    transport: &dyn Transport,
    read: &CatalogRead<'_>,
    agent_id: &str,
    real_tool: impl Fn(&str) -> bool,
    warnings: &mut Vec<Value>,
) -> AbilityNames {
    let reply = transport.management_on_run_scope(
        read.scope,
        read.identity,
        PROVIDER,
        "ability_access.list",
        json!({"agent_id": agent_id}),
    );
    let listed = match reply {
        Ok(value) => match serde_json::from_value::<Listed>(value) {
            Ok(listed) => listed,
            Err(error) => {
                tracing::debug!(%error, "could not decode the codemode ability list");
                return AbilityNames::default();
            }
        },
        Err(error) => {
            tracing::debug!(
                refusal = ?error.refusal_code(),
                transport = ?error.unknown_reason(),
                "could not read the codemode ability list"
            );
            return AbilityNames::default();
        }
    };
    build(listed, real_tool, warnings)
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
        let mut actions = BTreeMap::<_, Vec<_>>::new();
        for action in operations {
            actions
                .entry(action.replace('.', "_"))
                .or_default()
                .push(action);
        }
        let mut namespace = Namespace {
            ability,
            actions: BTreeMap::new(),
        };
        for (mapped, mut originals) in actions {
            if originals.len() > 1 {
                warn(
                    warnings,
                    &namespace.ability,
                    &format!("{name}.{mapped}"),
                    &format!("operations {} map to the same name", originals.join(", ")),
                );
            } else if !super::admission::valid_name(&mapped)
                || name.len() + 1 + mapped.len() > MAX_NAME_BYTES
            {
                warn(
                    warnings,
                    &namespace.ability,
                    &format!("{name}.{mapped}"),
                    "it is not a usable action name",
                );
            } else {
                namespace.actions.insert(mapped, originals.pop().unwrap());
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
