//! Resolve scope identity from approval rows, not from a worker or request payload.
use std::collections::BTreeSet;

use basal_host::{catalog_snapshot::CatalogSnapshot, transport::WireError};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::Value;

use crate::packages::pack_binding::{self, Binding};
use crate::{CoreError, Result};

// A superseded version is retained only for its own work. An instance can
// also retain coverage during import while its package version awaits approval.
fn candidates() -> String {
    format!("WITH work AS (
    SELECT flow_id,flow_version AS version FROM live_runs
    UNION SELECT h.flow_id,h.flow_version FROM run_history h JOIN obligations o USING(run_id)
        WHERE o.state<>'settled'
), candidates AS (
    SELECT f.flow_id,i.version,i.code_hash,i.install_id,i.author AS owner,i.manifest,
        NULL AS bindings,0 AS incarnation,w.version IS NOT NULL AS required,1 AS approved,0 AS instance,
        NULL AS pack_binding
    FROM installs i JOIN flows f USING(flow_id)
    LEFT JOIN work w ON w.flow_id=i.flow_id AND w.version=i.version
    WHERE f.removed=0 AND f.package IS NULL AND i.revoked_at IS NULL AND i.install_id IS NOT NULL
      AND (i.state='approved' OR (i.state='superseded' AND i.approved_at IS NOT NULL))
      AND (f.approved_version=i.version OR w.version IS NOT NULL)
    UNION ALL
    SELECT f.flow_id,i.version,v.code_hash,i.install_id,f.owner,v.manifest,t.params,
        COALESCE(t.incarnation,0),w.version IS NOT NULL,(a.state='approved' OR ca.card_id IS NOT NULL),1,
        {effective_binding}
    FROM instance_install_ids i JOIN flows f USING(flow_id)
    JOIN package_versions v ON v.package=f.package AND v.version=i.version
    JOIN package_approvals a ON a.package=v.package AND a.version=v.version AND a.code_hash=v.code_hash
    LEFT JOIN package_cards c ON c.package=v.package AND c.version=v.version
    LEFT JOIN package_catalog_card_approvals ca ON ca.package=v.package AND ca.version=v.version
        AND ca.agent_id=f.owner AND ca.agent_id<>'' AND a.state='pending'
        AND c.state IS NOT 'declined' AND NOT (c.state IS 'rejected' AND c.rejected_reason IS NULL)
    LEFT JOIN template_instances t USING(flow_id)
    LEFT JOIN work w ON w.flow_id=i.flow_id AND w.version=i.version
    WHERE f.removed=0 AND (t.expires_at IS NULL OR t.expires_at>?1)
      AND (f.approved_version=i.version OR w.version IS NOT NULL)
      AND a.state<>'revoked' AND (a.state='approved' OR ca.card_id IS NOT NULL OR (a.state='pending' AND w.version IS NOT NULL))
      AND NOT EXISTS(SELECT 1 FROM revoked_install_ids r WHERE r.install_id=a.install_id)
      AND NOT EXISTS(SELECT 1 FROM instance_revocations r WHERE r.flow_id=i.flow_id AND r.version=i.version)
) SELECT * FROM candidates c WHERE NOT EXISTS(
    SELECT 1 FROM revoked_install_ids r WHERE r.install_id=c.install_id
)", effective_binding = pack_binding::EFFECTIVE_BINDING)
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
    pub pack_binding: Option<String>,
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
        pack_binding: row.get(11)?,
    })
}

pub(super) fn all(conn: &Connection, now: i64) -> Result<Vec<Candidate>> {
    Ok(conn
        .prepare(&format!("{} ORDER BY flow_id,version", candidates()))?
        .query_map([now], candidate)?
        .collect::<rusqlite::Result<_>>()?)
}

pub(super) fn one(
    conn: &Connection,
    now: i64,
    flow: &str,
    version: u32,
) -> Result<Option<Candidate>> {
    Ok(conn
        .query_row(
            &format!("{} AND c.flow_id=?2 AND c.version=?3", candidates()),
            params![now, flow, version],
            candidate,
        )
        .optional()?)
}

impl Candidate {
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
            pack_binding: _,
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
        let pack_binding = self
            .pack_binding
            .as_deref()
            .map(pack_binding::decode_binding)
            .transpose()
            .map_err(|e| WireError::NeverSent(e.to_string()))?;
        target_modules(manifest, bindings.as_ref(), pack_binding.as_ref())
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
        .filter(|id| {
            catalog.module(id).is_some_and(|module| {
                module.provides("flow-scopes/v1") || module.provides("call-modes/v1")
            })
        })
        .collect()
}

pub(super) fn target_modules(
    manifest: &Value,
    bindings: Option<&Value>,
    pack_binding: Option<&Binding>,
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
    targets.extend(
        pack_binding
            .into_iter()
            .flat_map(Binding::granted_providers)
            .map(str::to_owned),
    );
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
