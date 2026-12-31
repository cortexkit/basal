//! Catalog observations and the store-only persona transition for package versions.

use basal_host::OpKind;
use basal_host::install_settings::InstallMode;
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize};

use super::{PackageError, approval_events, refused};
use crate::classify_cost::{ToolPolicies, ToolPolicy, is_model_tool, load_package};
use crate::grant_growth::{GrantVersion, compare};
use crate::install_policy::PersonaIntake;
use crate::persona::{Growth, OpKinds, OpObservation, Persona, PersonaSource, PersonaStatus};
use crate::{CoreError, Manifest, Runtime};

const CATALOG_UNAVAILABLE: &str = "persona_catalog_unavailable";

struct Existing {
    state: String,
    /// Whether this persona id already has a binding on the version. Its
    /// stored digest and source are not compared: a revised persona keeps it.
    bound: bool,
    /// The reason recorded on this persona's binding, if any. `status.reason`
    /// may instead carry a reason derived from how the version was approved;
    /// that one is reported to the caller but never written to the binding.
    stored_reason: Option<String>,
    status: PersonaStatus,
}

/// Why an approved version reports `approved: false` to a persona: the
/// version runs, but something other than a persona approved it. The name
/// follows the stored approval kind; a missing kind reads as `unknown`, as it
/// does in install status replies.
fn approved_by(kind: Option<&str>) -> &'static str {
    match kind {
        Some("card") => "approved_by_card",
        Some("import") => "approved_by_import",
        Some("policy") => "approved_by_policy",
        _ => "approved_by_unknown",
    }
}

fn existing(
    conn: &Connection,
    package: &str,
    version: u32,
    persona_id: &str,
) -> crate::Result<Option<Existing>> {
    let row = conn.query_row(
        "SELECT a.state,a.state='approved' AND a.approval_kind IS 'policy' AND a.approval_rule IS 'persona',
                p.digest,p.source,p.reason,p.grew,a.approval_kind
         FROM package_approvals a LEFT JOIN package_personas p
           ON p.package=a.package AND p.version=a.version AND p.persona_id=?3
         WHERE a.package=?1 AND a.version=?2",
        params![package, version, persona_id],
        |r| Ok((r.get::<_,String>(0)?, r.get::<_,bool>(1)?, r.get::<_,Option<String>>(2)?, r.get::<_,Option<String>>(3)?,
            r.get::<_,Option<String>>(4)?, r.get::<_,Option<String>>(5)?, r.get::<_,Option<String>>(6)?)),
    ).optional()?;
    row.map(
        |(state, approved, digest, source, stored_reason, grew, kind)| {
            // Decoding still rejects a corrupt stored source.
            let source: Option<PersonaSource> = decode_stored(source.as_deref())?;
            let bound = digest.is_some() && source.is_some();
            // A version approved some other way (for example by its own card)
            // still runs, but the persona did not approve it, so `approved` stays
            // false and the reason says why. A reason recorded on the binding wins.
            let derived =
                (state == "approved" && !approved).then(|| approved_by(kind.as_deref()).to_owned());
            let status = PersonaStatus {
                approved,
                reason: stored_reason.clone().or(derived),
                grew: decode_stored(grew.as_deref())?.unwrap_or_default(),
                ..PersonaStatus::default()
            };
            Ok(Existing {
                state,
                bound,
                stored_reason,
                status,
            })
        },
    )
    .transpose()
}

pub(super) fn status(
    conn: &Connection,
    package: &str,
    version: u32,
    persona_id: &str,
) -> crate::Result<Option<PersonaStatus>> {
    Ok(match existing(conn, package, version, persona_id)? {
        Some(row) if matches!(row.state.as_str(), "declined" | "revoked") => None,
        Some(row) => Some(row.status),
        None => Some(PersonaStatus::default()),
    })
}

pub(super) fn approved(conn: &Connection, package: &str, version: u32) -> crate::Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM package_approvals a
         WHERE a.package=?1 AND a.version=?2 AND a.state='approved'
         AND a.approval_kind='policy' AND a.approval_rule='persona'
         AND EXISTS(SELECT 1 FROM package_personas p WHERE p.package=a.package AND p.version=a.version))",
        params![package, version],
        |row| row.get(0),
    )?)
}

fn decode_stored<T: serde::de::DeserializeOwned>(value: Option<&str>) -> crate::Result<Option<T>> {
    value
        .map(serde_json::from_str)
        .transpose()
        .map_err(|e| CoreError::Corrupt(e.to_string()))
}

#[derive(Serialize, Deserialize)]
struct StoredOp {
    module: String,
    op: String,
    kind: StoredKind,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum StoredKind {
    Query,
    Mutate,
}

struct Baseline {
    version: u32,
    hash: Vec<u8>,
    manifest: String,
    kinds: Option<String>,
    policies: ToolPolicies,
}

fn baseline(conn: &Connection, next: &Manifest) -> crate::Result<Option<Baseline>> {
    // Prefer the observation that approved the version. For card approvals use
    // the first recorded observation, not a later binding's view of the catalog.
    let mut baseline = conn
        .query_row(
            "SELECT a.version,v.code_hash,v.manifest,(SELECT p.op_kinds FROM package_personas p
                WHERE p.package=a.package AND p.version=a.version AND p.op_kinds IS NOT NULL
                ORDER BY (p.reason IS NULL) DESC, p.rowid LIMIT 1)
         FROM package_approvals a JOIN package_versions v USING(package,version)
         WHERE a.package=?1 AND a.version<?2 AND a.state='approved'
         ORDER BY a.version DESC LIMIT 1",
            params![next.id, next.version],
            |r| {
                Ok(Baseline {
                    version: r.get(0)?,
                    hash: r.get(1)?,
                    manifest: r.get(2)?,
                    kinds: r.get(3)?,
                    policies: ToolPolicies::new(),
                })
            },
        )
        .optional()?;
    if let Some(baseline) = &mut baseline {
        baseline.policies = load_package(conn, &next.id, baseline.version)?;
    }
    Ok(baseline)
}

impl Baseline {
    fn identity(&self) -> (u32, &[u8]) {
        (self.version, &self.hash)
    }

    fn growth(&self, next: GrantVersion<'_>) -> crate::Result<Vec<Growth>> {
        let prev = Manifest::parse_stored(&self.manifest)
            .map_err(|e| CoreError::Corrupt(e.to_string()))?;
        let prev_kinds = decode_stored::<Vec<StoredOp>>(self.kinds.as_deref())?.map(|ops| {
            ops.into_iter()
                .map(|op| {
                    let kind = match op.kind {
                        StoredKind::Query => OpKind::Query,
                        StoredKind::Mutate => OpKind::Mutate,
                    };
                    (
                        (op.module, op.op),
                        OpObservation::Resolved {
                            kind,
                            model_tool: false,
                        },
                    )
                })
                .collect()
        });
        Ok(compare(
            GrantVersion {
                manifest: &prev,
                kinds: prev_kinds.as_ref(),
                policies: &self.policies,
            },
            next,
        ))
    }
}

fn growth(prev: Option<&Baseline>, next: GrantVersion<'_>) -> crate::Result<Vec<Growth>> {
    Ok(prev
        .map(|prev| prev.growth(next))
        .transpose()?
        .unwrap_or_default())
}

pub(super) struct Prepared {
    bound: Option<&'static str>,
    observed: Option<ObservedGrowth>,
}

struct ObservedGrowth {
    kinds: OpKinds,
    policies: ToolPolicies,
    baseline: Option<Baseline>,
    grew: Vec<Growth>,
}

fn observe_ops(
    rt: &Runtime,
    manifest: &Manifest,
) -> Result<OpKinds, basal_host::transport::WireError> {
    let catalog = rt.catalog();
    let snapshot = catalog.request_snapshot();
    let catalog = snapshot.as_deref().unwrap_or(catalog);
    let mut kinds = OpKinds::new();
    for grant in &manifest.ops {
        let key = (grant.module.clone(), grant.op.clone());
        let observation = match catalog
            .lookup_op(&key.0, &key.1)?
            .and_then(|decl| decl.kind)
        {
            None => OpObservation::Unresolved,
            Some(kind) => {
                let model_tool = catalog
                    .tool_contract(&key.0, &key.1)?
                    .as_ref()
                    .is_some_and(is_model_tool);
                OpObservation::Resolved { kind, model_tool }
            }
        };
        kinds.insert(key, observation);
    }
    Ok(kinds)
}

/// Observe the catalog only when a new binding could affect pending approval.
pub(super) fn prepare(
    rt: &Runtime,
    manifest: &Manifest,
    persona: &Persona,
    new_policies: Option<&ToolPolicies>,
) -> Result<Option<Prepared>, PackageError> {
    let (current, restored) = rt.store().read(|conn| {
        Ok((
            existing(conn, &manifest.id, manifest.version, &persona.id)?,
            super::restoring_approval(conn, &manifest.id, manifest.version)?,
        ))
    })?;
    if current.is_some_and(|row| row.state != "pending" || (row.bound && !restored)) {
        return Ok(None);
    }
    if manifest.params.is_some() || manifest.template.is_some() {
        let bound = crate::persona::persona_bound(manifest, &OpKinds::new())
            .err()
            .map(|v| v.code);
        return Ok(Some(Prepared {
            bound,
            observed: None,
        }));
    }

    let kinds = observe_ops(rt, manifest).map_err(|_| refused(CATALOG_UNAVAILABLE))?;
    if kinds
        .values()
        .any(|observation| *observation == OpObservation::Unresolved)
    {
        return Err(refused(CATALOG_UNAVAILABLE));
    }
    let bound = crate::persona::persona_bound(manifest, &kinds)
        .err()
        .map(|v| v.code);
    let (prev, policies) = rt.store().read(|conn| -> crate::Result<_> {
        let policies = match new_policies {
            Some(policies) => policies.clone(),
            None => load_package(conn, &manifest.id, manifest.version)?,
        };
        Ok((baseline(conn, manifest)?, policies))
    })?;
    if kinds.iter().any(|(key, observation)| {
        matches!(
            observation,
            OpObservation::Resolved {
                model_tool: true,
                ..
            }
        ) && policies.get(key) == Some(&ToolPolicy::Ordinary)
    }) {
        return Err(refused(CATALOG_UNAVAILABLE));
    }
    let grew = growth(
        prev.as_ref(),
        GrantVersion {
            manifest,
            kinds: Some(&kinds),
            policies: &policies,
        },
    )?;
    Ok(Some(Prepared {
        bound,
        observed: Some(ObservedGrowth {
            kinds,
            policies,
            baseline: prev,
            grew,
        }),
    }))
}

pub(super) enum Transition {
    Omit,
    Existing(PersonaStatus),
    Attach {
        status: PersonaStatus,
        /// The reason written to the new binding. It differs from
        /// `status.reason` only when that reason was derived from how an
        /// already-approved version was approved.
        stored_reason: Option<String>,
        kinds: Option<OpKinds>,
        approve: bool,
    },
}

// Use the same predicate to check whether a card is safe to withdraw and to
// withdraw it. An in-flight send or an ambiguous result may already be visible to the operator.
const UNSENT_CARD: &str = "answer_error IS NULL AND sending=0 AND
    (send_result IS NULL OR send_result IN ('never_sent','refused'))";

/// Plan the transition before writing, so a refusal cannot commit a partial registration.
pub(super) fn transition(
    tx: &Transaction,
    manifest: &Manifest,
    PersonaIntake { persona, mode }: PersonaIntake<'_>,
    prepared: Option<Prepared>,
) -> Result<Transition, PackageError> {
    let restored = super::restoring_approval(tx, &manifest.id, manifest.version)?;
    if let Some(row) = existing(tx, &manifest.id, manifest.version, &persona.id)? {
        if matches!(row.state.as_str(), "declined" | "revoked") {
            return Ok(Transition::Omit);
        }
        // A persona keeps its binding when its files change: a new revision of
        // the same persona (a new digest, as when its text is edited) ensures
        // the already-bound version without changing its approval. The flow's
        // bytes are what was approved, and they have not changed.
        if row.bound && !restored {
            return Ok(Transition::Existing(row.status));
        }
        if row.state == "approved" {
            return Ok(Transition::Attach {
                status: row.status,
                stored_reason: row.stored_reason,
                kinds: None,
                approve: false,
            });
        }
    }

    let Prepared { bound, observed } = prepared.ok_or_else(|| refused(CATALOG_UNAVAILABLE))?;
    let (kinds, grew) = match observed {
        None => (None, Vec::new()),
        Some(ObservedGrowth {
            kinds,
            policies,
            baseline: before,
            mut grew,
        }) => {
            let current = baseline(tx, manifest)?;
            if current.as_ref().map(Baseline::identity) != before.as_ref().map(Baseline::identity) {
                grew = growth(
                    current.as_ref(),
                    GrantVersion {
                        manifest,
                        kinds: Some(&kinds),
                        policies: &policies,
                    },
                )?;
            }
            (Some(kinds), grew)
        }
    };
    let source_reason = match persona.source {
        PersonaSource::Module { .. } | PersonaSource::Person {} => None,
        PersonaSource::Catalog { .. } => Some("persona_source_unverified"),
        PersonaSource::Agent { .. } => Some("persona_source_agent"),
    };
    let mut reason = source_reason
        .or(bound)
        .or_else(|| (!grew.is_empty()).then_some("persona_grew"));
    if reason.is_none() {
        let reached: bool = tx.query_row(
            &format!(
                "SELECT EXISTS(SELECT 1 FROM package_cards c JOIN package_approvals a USING(package,version)
             WHERE c.package=?1 AND c.version=?2 AND (NOT ?3 OR c.install_id IS a.install_id)
             AND NOT (c.state IN ('pending','withdrawn','refused') AND {UNSENT_CARD}))"
            ),
            params![manifest.id, manifest.version, restored],
            |r| r.get(0),
        )?;
        if reached {
            reason = Some("persona_card_exists");
        }
    }
    let reason = reason.or((mode == InstallMode::Ask).then_some("persona_approval_off"));
    Ok(Transition::Attach {
        status: PersonaStatus {
            approved: reason.is_none(),
            reason: reason.map(str::to_owned),
            grew,
            ..PersonaStatus::default()
        },
        stored_reason: reason.map(str::to_owned),
        kinds,
        approve: reason.is_none(),
    })
}

impl Transition {
    pub(super) fn apply(
        self,
        tx: &Transaction,
        manifest: &Manifest,
        persona: &Persona,
        now: i64,
    ) -> crate::Result<Option<PersonaStatus>> {
        let (status, stored_reason, kinds, approve) = match self {
            Self::Omit => return Ok(None),
            Self::Existing(status) => {
                // Omission means the persona's declaration no longer has a
                // title. Clear it so readers do not show a stale display name.
                tx.execute(
                    "UPDATE package_personas SET title=?4
                     WHERE package=?1 AND version=?2 AND persona_id=?3 AND title IS NOT ?4",
                    params![manifest.id, manifest.version, persona.id, persona.title],
                )?;
                return Ok(Some(status));
            }
            Self::Attach {
                status,
                stored_reason,
                kinds,
                approve,
            } => (status, stored_reason, kinds, approve),
        };
        let kinds = kinds.map(|kinds| {
            let ops: Vec<_> = kinds
                .into_iter()
                .filter_map(|((module, op), observation)| {
                    let kind = match observation {
                        OpObservation::Resolved {
                            kind: OpKind::Query,
                            ..
                        } => StoredKind::Query,
                        OpObservation::Resolved {
                            kind: OpKind::Mutate,
                            ..
                        } => StoredKind::Mutate,
                        OpObservation::Unresolved => return None,
                    };
                    Some(StoredOp { module, op, kind })
                })
                .collect();
            serde_json::json!(ops).to_string()
        });
        let grew = (!status.grew.is_empty()).then(|| serde_json::json!(status.grew).to_string());
        tx.execute(
            "INSERT INTO package_personas(package,version,persona_id,digest,source,op_kinds,reason,grew,title)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)
             ON CONFLICT(package,version,persona_id) DO UPDATE SET
                digest=excluded.digest,source=excluded.source,op_kinds=excluded.op_kinds,
                reason=excluded.reason,grew=excluded.grew,title=excluded.title",
            params![manifest.id, manifest.version, persona.id, persona.digest,
                serde_json::json!(persona.source).to_string(), kinds, stored_reason, grew, persona.title],
        )?;
        if approve {
            tx.execute(
                "UPDATE package_approvals SET state='approved',approval_kind='policy',approval_rule='persona'
                 WHERE package=?1 AND version=?2 AND state='pending'",
                params![manifest.id, manifest.version],
            )?;
            tx.execute(
                &format!(
                    "UPDATE package_cards SET state='withdrawn',decided_by='basal',decided_at=?3,
                 request=NULL,statements=NULL,statements_expires_at_ms=NULL,send_result='never_sent'
                 WHERE package=?1 AND version=?2 AND state='pending' AND {UNSENT_CARD}"
                ),
                params![manifest.id, manifest.version, now],
            )?;
            approval_events(tx, &manifest.id, manifest.version, now)?;
        }
        crate::persona_off::record_attached(tx, &manifest.id, manifest.version, &persona.id, now)?;
        crate::restore_at_rest::undo::mark_used_in_tx(tx)?;
        Ok(Some(status))
    }
}
