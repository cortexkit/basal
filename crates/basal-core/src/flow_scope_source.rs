//! Resolve scope identity from approval rows, not from a worker or request payload.
use std::collections::{BTreeSet, HashSet};

use basal_host::{catalog_snapshot::CatalogSnapshot, transport::WireError};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::Value;

use crate::{CoreError, Result};

// A superseded version is retained only for its own work. An instance can
// also retain coverage during import while its package version awaits approval.
//
// The text is a macro so that the query for one flow has the same rules as the
// query for all of them. The conditions on the flow stand inside the parts,
// where SQLite can look up that flow's rows. A condition on the result alone
// would leave it to build the candidates of every flow first.
macro_rules! candidates {
    // The plus sign keeps SQLite from going through all finished runs of the
    // flow in search of open obligations. It starts from the open obligations,
    // of which there are few, and looks up their runs.
    (one flow: $columns:literal) => {
        candidates!(
            $columns,
            live: " WHERE l.flow_id=?2",
            history: " AND +h.flow_id=?2",
            flow: " AND f.flow_id=?2"
        )
    };
    ($columns:literal, live: $live:literal, history: $history:literal, flow: $flow:literal) => {
        concat!("WITH work AS (
    SELECT flow_id,flow_version AS version FROM live_runs l", $live, "
    UNION SELECT h.flow_id,h.flow_version FROM run_history h JOIN obligations o USING(run_id)
        WHERE o.state<>'settled'", $history, "
), catalog_work AS (
    SELECT DISTINCT l.flow_id,l.flow_version AS version,p.install_id
    FROM live_runs l JOIN catalog_run_installs p USING(run_id,flow_id)", $live, "
), catalog_routes AS (
    SELECT f.flow_id,i.version,c.serving_install_id AS install_id
    FROM catalog_copies c JOIN flows f ON f.flow_id=c.flow_id AND f.package=c.package AND f.owner=c.agent_id
    JOIN catalog_installs i ON i.package=c.package AND i.version=c.version AND i.version=f.approved_version
    WHERE f.removed=0", $flow, " AND c.intent='on' AND c.serving_install_id IS NOT NULL
      AND (c.approved_card_id IS NOT NULL OR c.approved_via='catalog_install')
      AND EXISTS(SELECT 1 FROM catalog_installs active WHERE active.package=c.package AND active.installed=1)
      AND c.detach_generation IS NULL
    UNION SELECT flow_id,version,install_id FROM catalog_work
), candidates AS (
    SELECT f.flow_id,i.version,i.code_hash,i.install_id,i.author AS owner,i.manifest,
        NULL AS bindings,0 AS incarnation,w.version IS NOT NULL AS required,1 AS approved,0 AS instance,0 AS catalog
    FROM installs i JOIN flows f USING(flow_id)
    LEFT JOIN work w ON w.flow_id=i.flow_id AND w.version=i.version
    WHERE f.removed=0", $flow, " AND f.package IS NULL AND i.revoked_at IS NULL AND i.install_id IS NOT NULL
      AND (i.state='approved' OR (i.state='superseded' AND i.approved_at IS NOT NULL))
      AND (f.approved_version=i.version OR w.version IS NOT NULL)
    UNION ALL
    SELECT f.flow_id,i.version,v.code_hash,i.install_id,f.owner,v.manifest,t.params,
        COALESCE(t.incarnation,0),w.version IS NOT NULL,a.state='approved',1,0
    FROM instance_install_ids i JOIN flows f USING(flow_id)
    JOIN package_versions v ON v.package=f.package AND v.version=i.version
    JOIN package_approvals a ON a.package=v.package AND a.version=v.version AND a.code_hash=v.code_hash
    LEFT JOIN template_instances t USING(flow_id)
    LEFT JOIN work w ON w.flow_id=i.flow_id AND w.version=i.version
    WHERE f.removed=0", $flow, " AND (t.expires_at IS NULL OR t.expires_at>?1)
      AND (f.approved_version=i.version OR w.version IS NOT NULL)
      AND (a.state='approved' OR (a.state='pending' AND w.version IS NOT NULL))
       AND NOT EXISTS(SELECT 1 FROM revoked_install_ids r WHERE r.install_id=a.install_id)
       AND NOT EXISTS(SELECT 1 FROM instance_revocations r WHERE r.flow_id=i.flow_id AND r.version=i.version)
    UNION ALL
    SELECT f.flow_id,i.version,v.code_hash,i.install_id,f.owner,v.manifest,t.params,
        t.incarnation,w.version IS NOT NULL,1,1,0
    FROM instance_install_ids i JOIN flows f USING(flow_id) JOIN template_instances t USING(flow_id)
    JOIN catalog_installs v ON v.package=f.package AND v.version=i.version
    LEFT JOIN work w ON w.flow_id=i.flow_id AND w.version=i.version
    WHERE f.removed=0", $flow, " AND t.expires_at>?1 AND v.revoked_at IS NULL
      AND (t.current_version=i.version OR w.version IS NOT NULL)
      AND json_type(v.manifest,'$.params')='object'
      AND EXISTS(SELECT 1 FROM catalog_installs active WHERE active.package=v.package AND active.installed=1)
      AND NOT EXISTS(SELECT 1 FROM instance_revocations r WHERE r.flow_id=i.flow_id AND r.version=i.version)
    UNION ALL
    SELECT r.flow_id,i.version,i.code_hash,r.install_id,c.agent_id,i.manifest,
        NULL,0,w.install_id IS NOT NULL,1,1,1
    FROM catalog_routes r JOIN flows f USING(flow_id)
    JOIN catalog_copies c ON c.flow_id=f.flow_id AND c.package=f.package AND c.agent_id=f.owner
    JOIN catalog_installs i ON i.package=c.package AND i.version=r.version
    LEFT JOIN catalog_work w ON w.flow_id=r.flow_id AND w.version=r.version AND w.install_id=r.install_id
    WHERE i.revoked_at IS NULL", $flow, "
      AND NOT EXISTS(SELECT 1 FROM retired_agent_confirmations r WHERE r.agent_id=c.agent_id)
) SELECT ", $columns, " FROM candidates c WHERE NOT EXISTS(
    SELECT 1 FROM revoked_install_ids r WHERE r.install_id=c.install_id
)")
    };
}

const CANDIDATES: &str = candidates!("*", live: "", history: "", flow: "");

pub(super) const FLOW_ROUTES: &str = candidates!(one flow: "flow_id,version,install_id,catalog");

const ONE: &str = concat!(
    candidates!(one flow: "*"),
    " AND c.version=?3 AND
      ((?4 IS NULL AND c.catalog=0) OR (c.catalog=1 AND c.install_id=?4))"
);

#[cfg(test)]
thread_local! {
    /// Candidates read from SQLite on this thread, for tests that bound them.
    pub(super) static CANDIDATES_READ: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn count_read() {
    #[cfg(test)]
    CANDIDATES_READ.with(|read| read.set(read.get() + 1));
}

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

fn candidate(row: &rusqlite::Row<'_>) -> rusqlite::Result<Candidate> {
    count_read();
    Ok(Candidate {
        flow: row.get(0)?,
        version: row.get(1)?,
        hash: row.get(2)?,
        install: row.get(3)?,
        owner: row.get(4)?,
        manifest: row.get(5)?,
        bindings: row.get(6)?,
        incarnation: crate::store::read_unsigned(row, 7)?,
        required: row.get(8)?,
        approved: row.get(9)?,
        instance: row.get(10)?,
        catalog: row.get(11)?,
    })
}

pub(super) fn all(conn: &Connection, now: i64) -> Result<Vec<Candidate>> {
    Ok(conn
        .prepare(&format!("{CANDIDATES} ORDER BY flow_id,version,install_id"))?
        .query_map([now], candidate)?
        .collect::<rusqlite::Result<_>>()?)
}

/// The route keys of the candidates that [`all`] has for this flow.
pub(super) fn route_keys(conn: &Connection, now: i64, flow: &str) -> Result<HashSet<String>> {
    Ok(conn
        .prepare_cached(FLOW_ROUTES)?
        .query_map(params![now, flow], |row| {
            count_read();
            let install: String = row.get(2)?;
            let catalog: bool = row.get(3)?;
            Ok(route_key(
                &row.get::<_, String>(0)?,
                row.get(1)?,
                catalog.then_some(install.as_str()),
            ))
        })?
        .collect::<rusqlite::Result<_>>()?)
}

/// `catalog_install` is set for a version that a Catalog copy runs.
fn route_key(flow: &str, version: u32, catalog_install: Option<&str>) -> String {
    use basal_host::flow_scope::{catalog_flow_route_key, flow_route_key};
    match catalog_install {
        Some(install) => catalog_flow_route_key(flow, version, install),
        None => flow_route_key(flow, version),
    }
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
    Ok(conn
        .prepare_cached(ONE)?
        .query_row(params![now, flow, version, catalog_install], candidate)
        .optional()?)
}

pub(super) fn for_run(
    conn: &Connection,
    now: i64,
    flow: &str,
    version: u32,
    run: &str,
) -> Result<Option<Candidate>> {
    let install = catalog_run_install(conn, flow, run)?;
    one(conn, now, flow, version, install.as_deref())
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
        route_key(&self.flow, self.version, self.catalog_install())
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
