use std::collections::BTreeMap;

use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{PackageError, refused};
use crate::manifest::PACK_RUNTIME_UNAVAILABLE;
use crate::{CoreError, Manifest, Result, Runtime};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PackBindingRequest {
    package: String,
    version: u32,
    code_hash: String,
    agent_id: Option<String>,
    abilities: BTreeMap<String, AbilityBinding>,
    destinations: BTreeMap<String, BoundDestination>,
}

#[derive(Deserialize, Serialize, PartialEq)]
struct Binding {
    abilities: BTreeMap<String, AbilityBinding>,
    destinations: BTreeMap<String, BoundDestination>,
}

#[derive(Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct AbilityBinding {
    state: AbilityState,
    #[serde(skip_serializing_if = "Option::is_none")]
    scope: Option<Value>,
}

#[derive(Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "snake_case")]
enum AbilityState {
    Granted,
    NotRequired,
    Pending,
    Refused,
}

#[derive(Deserialize, Serialize, PartialEq)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum BoundDestination {
    Room { room_id: String },
    Notice { severity_max: String },
}

impl Binding {
    fn validate(&self, manifest: &Manifest) -> std::result::Result<(), PackageError> {
        let abilities = manifest.abilities.as_deref().unwrap_or_default();
        for token in self.abilities.keys() {
            if !abilities.iter().any(|a| a.token == *token) {
                return Err(refused("pack_binding_undeclared_ability"));
            }
        }
        let destinations = manifest.destinations.as_deref().unwrap_or_default();
        for (key, bound) in &self.destinations {
            let Some(declared) = destinations.iter().find(|d| d.key == *key) else {
                return Err(refused("pack_binding_undeclared_destination"));
            };
            match (declared.kind.as_str(), bound) {
                ("room", BoundDestination::Room { room_id }) => {
                    if room_id.is_empty() || room_id.contains('\0') {
                        return Err(refused("pack_binding_invalid_room"));
                    }
                }
                ("notice", BoundDestination::Notice { severity_max }) => {
                    if !matches!(
                        (declared.severity_max.as_deref(), severity_max.as_str()),
                        (Some("info"), "info") | (Some("attention"), "info" | "attention")
                    ) {
                        return Err(refused("pack_binding_invalid_severity"));
                    }
                }
                _ => return Err(refused("pack_binding_destination_kind_mismatch")),
            }
        }
        Ok(())
    }

    fn complete(&self, manifest: &Manifest) -> bool {
        manifest.abilities.iter().flatten().all(|ability| {
            self.abilities.get(&ability.token).is_some_and(|binding| {
                matches!(
                    binding.state,
                    AbilityState::Granted | AbilityState::NotRequired
                )
            })
        }) && manifest
            .destinations
            .iter()
            .flatten()
            .all(|destination| self.destinations.contains_key(&destination.key))
    }
}

fn decode_binding(text: &str) -> Result<Binding> {
    serde_json::from_str(text).map_err(|e| CoreError::Corrupt(format!("pack binding: {e}")))
}

fn decode_manifest(text: &str) -> Result<Manifest> {
    Manifest::parse_stored(text).map_err(|e| CoreError::Corrupt(e.to_string()))
}

/// A scoped binding takes precedence as a whole; an incomplete one must not
/// borrow a capability or destination from the package-wide binding.
pub(crate) fn hold_reason(
    conn: &Connection,
    flow: &str,
    version: u32,
) -> Result<Option<&'static str>> {
    let stored = conn
        .query_row(
            "SELECT v.manifest, (SELECT b.binding FROM package_pack_bindings b
           WHERE b.package=v.package AND b.version=v.version AND b.agent_id IN ('', f.owner)
           ORDER BY (b.agent_id <> '') DESC LIMIT 1)
         FROM flows f JOIN package_versions v ON v.package=f.package
         WHERE f.flow_id=?1 AND v.version=?2
           AND (json_type(v.manifest, '$.abilities') IS NOT NULL
             OR json_type(v.manifest, '$.destinations') IS NOT NULL)",
            params![flow, version],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?)),
        )
        .optional()?;
    let Some((manifest, binding)) = stored else {
        return Ok(None);
    };
    let complete = match binding {
        Some(text) => decode_binding(&text)?.complete(&decode_manifest(&manifest)?),
        None => false,
    };
    Ok(Some(if complete {
        PACK_RUNTIME_UNAVAILABLE
    } else {
        "pack_binding_incomplete"
    }))
}

impl Runtime {
    pub fn record_pack_binding(
        &self,
        request: PackBindingRequest,
    ) -> std::result::Result<bool, PackageError> {
        let PackBindingRequest {
            package,
            version,
            code_hash,
            agent_id,
            abilities,
            destinations,
        } = request;
        if package.is_empty()
            || version == 0
            || agent_id
                .as_deref()
                .is_some_and(|id| id.is_empty() || id.contains('\0'))
        {
            return Err(refused("pack_binding_invalid_params"));
        }
        let agent = agent_id.as_deref().unwrap_or_default();
        let binding = Binding {
            abilities,
            destinations,
        };
        let applied = self.store().write(|tx| {
            let apply = || -> std::result::Result<bool, PackageError> {
                let version_row = tx.query_row(
                    "SELECT manifest,code_hash FROM package_versions WHERE package=?1 AND version=?2",
                    params![package, version],
                    |r| Ok((r.get::<_, String>(0)?, r.get::<_, Vec<u8>>(1)?)),
                ).optional()?.ok_or_else(|| refused("pack_binding_version_unregistered"))?;
                if crate::ids::hex(&version_row.1) != code_hash {
                    return Err(refused("pack_binding_hash_mismatch"));
                }
                let manifest = decode_manifest(&version_row.0)?;
                if !manifest.is_pack() {
                    return Err(refused("pack_binding_not_pack"));
                }
                binding.validate(&manifest)?;
                let prior: Option<String> = tx.query_row(
                    "SELECT binding FROM package_pack_bindings WHERE package=?1 AND version=?2 AND agent_id=?3",
                    params![package, version, agent],
                    |r| r.get(0),
                ).optional()?;
                if let Some(prior) = prior && decode_binding(&prior)? == binding {
                    return Ok(false);
                }
                let encoded = serde_json::to_string(&binding)
                    .map_err(|e| CoreError::Corrupt(format!("pack binding: {e}")))?;
                tx.execute(
                    "INSERT INTO package_pack_bindings(package,version,agent_id,binding) VALUES (?1,?2,?3,?4)
                     ON CONFLICT(package,version,agent_id) DO UPDATE SET binding=excluded.binding",
                    params![package, version, agent, encoded],
                )?;
                Ok(true)
            };
            match apply() {
                Err(PackageError::Store(error)) => Err(error),
                other => Ok(other),
            }
        })??;
        if applied {
            self.shared.signal.bump();
        }
        Ok(applied)
    }
}
