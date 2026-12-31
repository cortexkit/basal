//! Resolve scope identity from approval rows, not from a worker or request payload.
use std::collections::{BTreeSet, HashSet};

use basal_host::{catalog_snapshot::CatalogSnapshot, transport::WireError};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::Value;

use crate::{CoreError, Result, standing};

#[cfg(test)]
pub(super) use standing::{CANDIDATES_READ, FLOW_ROUTES};

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Candidate {
    pub flow: String,
    pub version: u32,
    pub hash: Vec<u8>,
    pub install: String,
    pub owner: Option<String>,
    pub manifest: String,
    pub bindings: Option<String>,
    pub incarnation: u64,
    pub required: bool,
    pub approved: bool,
    pub instance: bool,
    pub catalog: bool,
}

#[derive(PartialEq, Eq)]
pub(super) enum ScopeAgent<'a> {
    None,
    Instance(&'a str),
    Author(&'a str),
}

impl ScopeAgent<'_> {
    pub fn resolve<E>(
        &self,
        resolve_author: impl FnOnce(&str) -> std::result::Result<Option<String>, E>,
    ) -> std::result::Result<Option<String>, E> {
        match self {
            Self::None => Ok(None),
            Self::Instance(owner) => Ok(Some((*owner).into())),
            Self::Author(author) => resolve_author(author),
        }
    }
}

pub(super) struct ScopeInputs<'a> {
    pub agent: ScopeAgent<'a>,
    pub targets: std::result::Result<BTreeSet<String>, WireError>,
}

impl From<standing::ScopeRow> for Candidate {
    fn from(row: standing::ScopeRow) -> Self {
        debug_assert!((row.current || row.required) && !row.revoked);
        Self {
            flow: row.flow,
            version: row.version,
            hash: row.hash,
            install: row.install,
            owner: row.owner,
            manifest: row.manifest,
            bindings: row.bindings,
            incarnation: row.incarnation,
            required: row.required,
            approved: row.approved,
            instance: row.source != standing::Source::Own,
            catalog: row.source == standing::Source::CatalogCopy,
        }
    }
}

pub(super) fn all(conn: &Connection, now: i64) -> Result<Vec<Candidate>> {
    Ok(standing::scope_all(conn, now)?
        .into_iter()
        // Retained Catalog work can keep its route when the package is missing,
        // revoked, or awaiting local confirmation. It is not approval to
        // publish a head or authorize a new target lease.
        .filter(|row| {
            row.approved
                || !matches!(
                    row.source,
                    standing::Source::CatalogCopy | standing::Source::CatalogTemplate
                )
        })
        .map(Candidate::from)
        .collect())
}

/// Route identities for this flow, including routes still retained by work.
pub(super) fn route_keys(conn: &Connection, now: i64, flow: &str) -> Result<HashSet<String>> {
    standing::scope_route_keys(conn, now, flow)
}

/// The candidate that [`all`] has for this version of the flow, or for this
/// install of it if a Catalog copy runs it.
pub(super) fn one(
    conn: &Connection,
    now: i64,
    flow: &str,
    version: u32,
    catalog_install: Option<&str>,
) -> Result<Option<Candidate>> {
    Ok(standing::scope_one(conn, now, flow, version, catalog_install)?.map(Candidate::from))
}

pub(super) fn for_run(
    conn: &Connection,
    now: i64,
    flow: &str,
    version: u32,
    run: &str,
) -> Result<Option<Candidate>> {
    if crate::restore_at_rest::undo::denial::is_run_denied(conn, run)? {
        return Ok(None);
    }
    let install = catalog_run_install(conn, flow, run)?;
    one(conn, now, flow, version, install.as_deref())
}

pub(super) fn catalog_dispatch(
    conn: &Connection,
    now: i64,
    flow: &str,
    version: u32,
    run: &str,
) -> Result<Option<Candidate>> {
    let install = catalog_run_install(conn, flow, run)?;
    if install.is_none() && !standing::has_catalog_template_pin(conn, flow, version)? {
        return Ok(None);
    }
    Ok(
        standing::scope_dispatch(conn, now, flow, version, install.as_deref(), run)?
            .filter(|row| {
                row.approved
                    && matches!(
                        row.source,
                        standing::Source::CatalogCopy | standing::Source::CatalogTemplate
                    )
            })
            .map(Candidate::from),
    )
}

impl Candidate {
    pub(super) fn same_identity(&self, current: &Self) -> bool {
        self.flow == current.flow
            && self.version == current.version
            && self.install == current.install
            && self.incarnation == current.incarnation
            && self.hash == current.hash
            && self.owner == current.owner
            && self.manifest == current.manifest
            && self.bindings == current.bindings
            && self.catalog == current.catalog
            && self.instance == current.instance
    }
}

pub(super) fn catalog_run_install(
    conn: &Connection,
    flow: &str,
    run: &str,
) -> Result<Option<String>> {
    Ok(conn
        .query_row(
            "SELECT install_id FROM catalog_run_installs WHERE run_id=?1 AND flow_id=?2",
            params![run, flow],
            |r| r.get(0),
        )
        .optional()?)
}

impl Candidate {
    pub fn catalog_install(&self) -> Option<&str> {
        self.catalog.then_some(&self.install)
    }

    pub fn route_key(&self) -> String {
        standing::route_key(&self.flow, self.version, self.catalog_install())
    }

    pub fn changed_scope_input(&self, current: &Self) -> Option<&'static str> {
        if self == current {
            return None;
        }
        let Self {
            flow,
            version,
            hash,
            install,
            owner,
            manifest: _,
            bindings: _,
            incarnation,
            required,
            approved,
            instance,
            catalog,
        } = self;
        for (input, changed) in [
            (
                "candidate_set",
                *flow != current.flow || *version != current.version,
            ),
            ("code_hash", *hash != current.hash),
            ("install_id", *install != current.install),
            ("owner", *owner != current.owner),
            ("incarnation", *incarnation != current.incarnation),
            ("required", *required != current.required),
            ("approved", *approved != current.approved),
            ("instance", *instance != current.instance),
            ("catalog", *catalog != current.catalog),
        ] {
            if changed {
                return Some(input);
            }
        }
        let (Ok(before), Ok(after)) = (self.scope_inputs(), current.scope_inputs()) else {
            return Some("manifest");
        };
        if before.agent != after.agent {
            return Some("agent_authority");
        }
        (before.targets != after.targets).then_some("targets")
    }

    pub fn scope_inputs(&self) -> Result<ScopeInputs<'_>> {
        let manifest = self.manifest()?;
        Ok(ScopeInputs {
            agent: self.scope_agent_input(&manifest),
            targets: self.targets(&manifest),
        })
    }

    pub fn scope_agent<E>(
        &self,
        manifest: &Value,
        resolve_author: impl FnOnce(&str) -> std::result::Result<Option<String>, E>,
    ) -> std::result::Result<Option<String>, E> {
        self.scope_agent_input(manifest).resolve(resolve_author)
    }

    fn scope_agent_input(&self, manifest: &Value) -> ScopeAgent<'_> {
        if self.instance {
            return self
                .owner
                .as_deref()
                .map_or(ScopeAgent::None, ScopeAgent::Instance);
        }
        // Workspace and global scopes do not carry their author's agent authority.
        if matches!(
            manifest.pointer("/audience/kind").and_then(Value::as_str),
            Some("global" | "workspace")
        ) {
            return ScopeAgent::None;
        }
        match self.owner.as_deref() {
            Some(owner)
                if owner != crate::decisions::OPERATOR_ACTOR
                    && owner != crate::decisions::LOCAL_AUTHOR =>
            {
                ScopeAgent::Author(owner)
            }
            _ => ScopeAgent::None,
        }
    }

    pub fn manifest(&self) -> Result<Value> {
        serde_json::from_str(&self.manifest)
            .map_err(|e| CoreError::Corrupt(format!("scope manifest: {e}")))
    }

    pub fn targets(&self, manifest: &Value) -> std::result::Result<BTreeSet<String>, WireError> {
        let bindings: Option<Value> = self
            .bindings
            .as_deref()
            .map(serde_json::from_str)
            .transpose()
            .map_err(|e| WireError::NeverSent(format!("scope bindings: {e}")))?;
        target_modules(manifest, bindings.as_ref())
    }
}

pub(super) fn refused(code: &str, message: impl Into<String>) -> WireError {
    WireError::Refused {
        code: code.into(),
        message: message.into(),
    }
}

pub(super) fn eligible_targets(
    targets: BTreeSet<String>,
    catalog: &CatalogSnapshot,
) -> BTreeSet<String> {
    targets
        .into_iter()
        .filter(|id| catalog.module(id).is_some_and(accepts_scopes))
        .collect()
}

fn accepts_scopes(module: &basal_host::catalog_snapshot::Module) -> bool {
    module.provides("flow-scopes/v1") || module.provides("call-modes/v1")
}

/// Every module `eligible_targets` lets through: all that an access record
/// takes from the daemon's catalog.
pub(super) fn target_providers(catalog: &CatalogSnapshot) -> BTreeSet<String> {
    catalog
        .modules()
        .filter(|(_, module)| accepts_scopes(module))
        .map(|(id, _)| id.to_owned())
        .collect()
}

pub(super) fn target_modules(
    manifest: &Value,
    bindings: Option<&Value>,
) -> std::result::Result<BTreeSet<String>, WireError> {
    let mut targets = BTreeSet::from([basal_host::core_identity::CORE_MODULE.into()]);
    if manifest.get("llm").is_some_and(|v| !v.is_null()) {
        targets.insert("broca".into());
    }
    if ["browser", "computer", "computer_use"]
        .iter()
        .any(|key| manifest.get(key).is_some_and(|v| !v.is_null()))
    {
        targets.insert("cerebellum".into());
    }
    let add_target = |module: &str| {
        let module = if let Some((bindings, name)) = bindings.zip(module.strip_prefix("$params.")) {
            bindings[name].as_str()
                .filter(|value| !value.is_empty() && !value.starts_with("$params."))
                .ok_or_else(|| refused("flow_scope_param_invalid", format!("the flow's `{name}` setting must name a module; this instance has no usable value for it, so its scope stays withdrawn until the setting is bound")))?
        } else {
            module
        };
        targets.insert(canonical_module(module).into());
        Ok(())
    };
    visit_granted_modules(|path| manifest.pointer(path), add_target)?;
    if targets.len() > 16 {
        return Err(refused(
            "flow_scope_too_many_targets",
            format!("flow needs {} target modules; maximum is 16", targets.len()),
        ));
    }
    Ok(targets)
}

/// Fixed external modules named in a validated, approved template manifest.
pub fn template_required_modules(manifest: &Value) -> Result<BTreeSet<String>> {
    let mut modules = BTreeSet::new();
    visit_granted_modules(
        |path| manifest.pointer(path).filter(|entries| !entries.is_null()),
        |module| {
            let module = canonical_module(module);
            if !matches!(module, "basal" | basal_host::core_identity::CORE_MODULE)
                && !crate::templates::is_placeholder(module)
            {
                modules.insert(module.into());
            }
            Ok(())
        },
    )
    .map_err(|error| CoreError::Corrupt(format!("approved template module grants: {error:?}")))?;
    Ok(modules)
}

fn canonical_module(module: &str) -> &str {
    if module == crate::manifest::LEGACY_PREFRONTAL {
        basal_host::core_identity::CORE_MODULE
    } else {
        module
    }
}

fn visit_granted_modules<'a>(
    entries_at: impl Fn(&str) -> Option<&'a Value>,
    mut visit: impl FnMut(&str) -> std::result::Result<(), WireError>,
) -> std::result::Result<(), WireError> {
    for (path, field, entry) in [
        ("/ops", "ops", "op"),
        ("/trigger/events", "trigger.events", "event trigger"),
    ] {
        let Some(entries) = entries_at(path) else {
            continue;
        };
        let entries = entries.as_array().ok_or_else(|| {
            refused(
                "elicitation_invalid_request",
                format!("{field} must be an array"),
            )
        })?;
        for item in entries {
            let module = item["module"]
                .as_str()
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    refused(
                        "elicitation_invalid_request",
                        format!("each {entry} needs a target module"),
                    )
                })?;
            visit(module)?;
        }
    }
    Ok(())
}
