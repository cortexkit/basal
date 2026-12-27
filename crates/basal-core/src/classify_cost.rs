//! Dollar accounting shared by program and flow calls to model tools.

use basal_host::transport::WireError;
use cortexkit_llm_tools::errors::{Refusal, RefusalDetail};
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde_json::Value;
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ToolPolicy {
    Ordinary,
    /// Dollar-accounted model tool. Existing installs and packages store this policy as `classify`.
    Classify,
    LegacyOrdinary,
}

impl ToolPolicy {
    fn as_str(self) -> &'static str {
        match self {
            Self::Ordinary => "ordinary",
            Self::Classify => "classify",
            Self::LegacyOrdinary => "legacy_ordinary",
        }
    }
}

pub type ToolPolicies = BTreeMap<(String, String), ToolPolicy>;

/// Reads provider metadata only while validating an install or a dry run.
pub fn snapshot(
    manifest: &crate::Manifest,
    catalog: &dyn basal_host::Catalog,
) -> Result<ToolPolicies, crate::InstallError> {
    let mut policies = ToolPolicies::new();
    for grant in &manifest.ops {
        let policy = policy_for(manifest, catalog, &grant.module, &grant.op)?;
        policies.insert((grant.module.clone(), grant.op.clone()), policy);
    }
    Ok(policies)
}

pub fn policy_for(
    manifest: &crate::Manifest,
    catalog: &dyn basal_host::Catalog,
    module: &str,
    op: &str,
) -> Result<ToolPolicy, crate::InstallError> {
    let entry = catalog.tool_contract(module, op).map_err(|error| {
        crate::InstallError::ToolContractUnreadable {
            module: module.into(),
            op: op.into(),
            reason: error.to_string(),
        }
    })?;
    crate::flow_ops::validate(catalog, module, op, entry.as_ref())?;
    policy_for_entry(manifest, module, op, entry.as_ref())
}

pub(crate) fn policy_for_entry(
    manifest: &crate::Manifest,
    module: &str,
    op: &str,
    entry: Option<&Value>,
) -> Result<ToolPolicy, crate::InstallError> {
    if entry.is_some_and(is_model_tool) {
        if manifest.model_cost_usd.is_none() {
            return Err(crate::InstallError::ModelCostCapRequired {
                module: module.into(),
                op: op.into(),
            });
        }
        Ok(ToolPolicy::Classify)
    } else {
        if let Some(entry) = entry
            && requires_ceiling(entry)
        {
            return Err(crate::InstallError::ModelToolUntagged {
                module: module.into(),
                op: op.into(),
            });
        }
        Ok(ToolPolicy::Ordinary)
    }
}

pub fn record_install(
    tx: &Transaction<'_>,
    flow: &str,
    version: u32,
    policies: &ToolPolicies,
) -> crate::Result<()> {
    for ((module, op), policy) in policies {
        tx.execute("INSERT INTO install_tool_policies(flow_id,version,module,op,policy) VALUES (?1,?2,?3,?4,?5)",
            params![flow,version,module,op,policy.as_str()])?;
    }
    Ok(())
}

pub fn record_package(
    tx: &Transaction<'_>,
    package: &str,
    version: u32,
    policies: &ToolPolicies,
) -> crate::Result<()> {
    for ((module, op), policy) in policies {
        tx.execute("INSERT INTO package_tool_policies(package,version,module,op,policy) VALUES (?1,?2,?3,?4,?5)",
            params![package,version,module,op,policy.as_str()])?;
    }
    Ok(())
}

/// Loads the immutable version used by this run, not the flow's current version.
pub fn load(conn: &Connection, flow: &str, version: u32) -> crate::Result<ToolPolicies> {
    load_rows(conn, "SELECT module,op,policy FROM install_tool_policies WHERE flow_id=?1 AND version=?2
        UNION ALL SELECT p.module,p.op,p.policy FROM package_tool_policies p JOIN flows f ON f.package=p.package WHERE f.flow_id=?1 AND p.version=?2
        UNION ALL SELECT p.module,p.op,p.policy FROM catalog_tool_policies p JOIN flows f ON f.package=p.package WHERE f.flow_id=?1 AND p.version=?2", flow, version)
}

pub(crate) fn record_catalog(
    tx: &Transaction<'_>,
    package: &str,
    version: u32,
    policies: &ToolPolicies,
) -> crate::Result<()> {
    let mut stmt = tx.prepare("INSERT INTO catalog_tool_policies(package,version,module,op,policy) VALUES (?1,?2,?3,?4,?5)")?;
    for ((module, op), policy) in policies {
        stmt.execute(params![package, version, module, op, policy.as_str()])?;
    }
    Ok(())
}

pub(crate) fn repair_catalog(
    tx: &Transaction<'_>,
    package: &str,
    version: u32,
    policies: &ToolPolicies,
) -> crate::Result<()> {
    let mut statement = tx.prepare(
        "SELECT module,op,policy FROM catalog_tool_policies
         WHERE package=?1 AND version=?2 ORDER BY module,op",
    )?;
    let mut stored = statement.query(params![package, version])?;
    // Compare the copied values as text, without interpreting them as policies.
    let mut matches = true;
    for ((module, op), policy) in policies {
        matches = stored.next()?.is_some_and(|row| {
            row.get_ref(0).ok().and_then(|v| v.as_str().ok()) == Some(module)
                && row.get_ref(1).ok().and_then(|v| v.as_str().ok()) == Some(op)
                && row.get_ref(2).ok().and_then(|v| v.as_str().ok()) == Some(policy.as_str())
        });
        if !matches {
            break;
        }
    }
    if matches && stored.next()?.is_none() {
        return Ok(());
    }
    drop(stored);
    // Replace the whole set, including copied policies the package no longer declares.
    tx.execute(
        "DELETE FROM catalog_tool_policies WHERE package=?1 AND version=?2",
        params![package, version],
    )?;
    record_catalog(tx, package, version, policies)
}

pub(crate) fn load_catalog(
    conn: &Connection,
    package: &str,
    version: u32,
) -> crate::Result<ToolPolicies> {
    load_rows(
        conn,
        "SELECT module,op,policy FROM catalog_tool_policies WHERE package=?1 AND version=?2",
        package,
        version,
    )
}

pub(crate) fn load_package(
    conn: &Connection,
    package: &str,
    version: u32,
) -> crate::Result<ToolPolicies> {
    load_rows(
        conn,
        "SELECT module,op,policy FROM package_tool_policies WHERE package=?1 AND version=?2",
        package,
        version,
    )
}

fn load_rows(conn: &Connection, sql: &str, id: &str, version: u32) -> crate::Result<ToolPolicies> {
    let mut stmt = conn.prepare(sql)?;
    let rows = stmt.query_map(params![id, version], |r| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, String>(1)?,
            r.get::<_, String>(2)?,
        ))
    })?;
    let mut policies = ToolPolicies::new();
    for row in rows {
        let (module, op, policy) = row?;
        let policy = match policy.as_str() {
            "ordinary" => ToolPolicy::Ordinary,
            "classify" => ToolPolicy::Classify,
            "legacy_ordinary" => ToolPolicy::LegacyOrdinary,
            _ => {
                return Err(crate::CoreError::Corrupt(format!(
                    "unknown tool policy {policy}"
                )));
            }
        };
        policies.insert((module, op), policy);
    }
    Ok(policies)
}

const MODEL_TOOL_TAGS: &[&str] = &[
    cortexkit_llm_tools::classify::TAG,
    cortexkit_llm_tools::complete::TAG,
    cortexkit_llm_tools::extract::TAG,
];

/// Recognizes the contract rather than a particular provider or tool alias.
pub(crate) fn is_model_tool(entry: &Value) -> bool {
    entry["capabilities"].as_array().is_some_and(|tags| {
        tags.iter()
            .filter_map(Value::as_str)
            .any(|tag| MODEL_TOOL_TAGS.contains(&tag))
    })
}

pub fn requires_ceiling(entry: &Value) -> bool {
    entry["input_schema"]["required"]
        .as_array()
        .is_some_and(|required| required.iter().any(|field| field == "max_cost_usd"))
}

pub const DEFAULT_USD: f64 = 0.50;

/// Leaves invalid caller ceilings untouched so schema validation names the field.
pub fn clamp(input: &mut Value, remaining: f64) {
    if input.get("max_cost_usd").is_none() {
        input["max_cost_usd"] = remaining.into();
    } else if let Some(wanted) = input["max_cost_usd"].as_f64().filter(|v| *v >= 0.0) {
        input["max_cost_usd"] = wanted.min(remaining).into();
    }
}

fn exhausted() -> WireError {
    WireError::RefusedDetails {
        code: "budget_exhausted".into(),
        message: "model_cost_usd budget exhausted".into(),
        detail: serde_json::json!({"budget":"model_cost_usd","reason":"model_cost_usd"}),
    }
}

pub fn spent(conn: &Connection, kind: &str, run: &str) -> crate::Result<f64> {
    Ok(conn.query_row("SELECT COALESCE(SUM(COALESCE(charged,reserved)),0) FROM classify_costs WHERE kind=?1 AND run_id=?2",
        params![kind,run], |r| r.get(0))?)
}

/// Reserves the whole ceiling of a program's call atomically, including
/// concurrent in-flight calls, and lowers the ceiling in `input` to what is
/// left. The caller sends `input` as it is afterwards. No program call is ever
/// sent again after a restart, so the row keeps only the amount and an empty
/// placeholder for the arguments. For the same reason a second reservation at
/// one position is an error.
pub fn reserve(
    tx: &Transaction<'_>,
    run: &str,
    position: u64,
    now: i64,
    per_run: f64,
    input: &mut Value,
) -> crate::Result<Result<(), WireError>> {
    if !input.is_object() {
        return Ok(Err(WireError::Refused {
            code: "invalid_params".into(),
            message: "model tool arguments must be an object".into(),
        }));
    }
    let position = crate::store::sqlite_integer(position)?;
    let reserved_before: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM classify_costs WHERE kind='program' AND run_id=?1 AND position=?2)",
        params![run, position],
        |r| r.get(0),
    )?;
    if reserved_before {
        return Err(crate::CoreError::Invalid(format!(
            "call {position} of this program has already reserved its money"
        )));
    }
    let remaining = per_run - spent(tx, "program", run)?;
    if remaining <= 0.0 {
        return Ok(Err(exhausted()));
    }
    clamp(input, remaining);
    let Some(reserved) = input["max_cost_usd"]
        .as_f64()
        .filter(|n| n.is_finite() && *n >= 0.0)
    else {
        return Ok(Err(WireError::RefusedDetails {
            code: "invalid_params".into(),
            message: "max_cost_usd must be non-negative".into(),
            detail: serde_json::json!({"field":"max_cost_usd"}),
        }));
    };
    tx.execute(
        "INSERT INTO classify_costs(kind,run_id,position,created_at,reserved,args) VALUES ('program',?1,?2,?3,?4,'{}')",
        params![run, position, now, reserved],
    )?;
    Ok(Ok(()))
}

/// Refusals where no provider call was made, so the call is free.
/// Anything else is charged the reservation because basal can't prove it was
/// free. Producers that mark a refusal's spend never reach this list: it
/// settles only refusals that carry no spend marker at all.
const FREE_REFUSAL_CODES: &[&str] = &[
    "invalid_params",
    "scope_required",
    "flow_scope_required",
    "cost_unpriceable",
    "cost_exceeded",
    "provider_not_allowed",
    "not_started",
    "tool_unavailable",
    "denied",
    "cancelled",
    "parent_scope_pending",
    "invalid_request",
    "tool_schema_changed",
    "tool_semantics_changed",
    "model_unknown",
    "model_not_classifier",
    "image_unavailable",
    "image_source_unavailable",
    "flow_not_approved",
    "unknown_method",
];

/// Rebuilds the refusal from its code and optional detail. A present but
/// unreadable spend field must not look like a legacy refusal with no marker.
fn refusal_from_reply(code: &str, detail: Option<&Value>) -> Option<Refusal> {
    let refusal =
        cortexkit_llm_tools::errors::refusal(code, "").unwrap_or_else(|| Refusal::new(code, ""));
    let Some(detail) = detail else {
        return Some(refusal);
    };
    let markers = ["cost_usd", "cost_unknown", "no_spend"];
    if markers
        .iter()
        .any(|field| detail.get(field).is_some_and(Value::is_null))
    {
        return None;
    }
    match serde_json::from_value::<RefusalDetail>(detail.clone()) {
        Ok(detail) => Some(refusal.with_detail(detail)),
        Err(_) if markers.iter().any(|field| detail.get(field).is_some()) => None,
        Err(_) => Some(refusal),
    }
}

/// What to charge a refused call, honoring the spend marker its producer set.
/// `reserved` is the ceiling the call reserved. A malformed marker is not
/// proof the call was free, so it keeps that reservation.
fn refused_charge(code: &str, detail: Option<&Value>, reserved: f64) -> f64 {
    use cortexkit_llm_tools::errors::{RefusalSpend, refusal_spend};

    let spend = refusal_from_reply(code, detail)
        .ok_or_else(|| "could not decode refusal spend fields".to_owned())
        .and_then(|refusal| refusal_spend(&refusal).map_err(|error| error.to_string()));
    match spend {
        Ok(RefusalSpend::Measured(cost)) => cost,
        Ok(RefusalSpend::ChargeCeiling) => reserved,
        Ok(RefusalSpend::NoSpend) => 0.0,
        // No marker at all: an older producer, settled by basal's own policy.
        Ok(RefusalSpend::Undeclared) => {
            if FREE_REFUSAL_CODES.contains(&code) {
                0.0
            } else {
                reserved
            }
        }
        // A malformed marker is not proof the call was free.
        Err(violation) => {
            tracing::warn!(
                code,
                %violation,
                reserved,
                "model tool refusal carries a malformed spend marker; charging the reservation"
            );
            reserved
        }
        // The enum is non-exhaustive; a marker basal can't read is unproven.
        Ok(_) => reserved,
    }
}

/// An unknown outcome keeps its reservation; a known pre-model refusal is free.
pub fn settle(
    tx: &Transaction<'_>,
    kind: &str,
    run: &str,
    position: u64,
    value: Option<&Value>,
    code: Option<&str>,
) -> crate::Result<()> {
    let position = crate::store::sqlite_integer(position)?;
    let reserved: Option<f64> = tx.query_row("SELECT reserved FROM classify_costs WHERE kind=?1 AND run_id=?2 AND position=?3 AND charged IS NULL",
        params![kind,run,position], |r| r.get(0)).optional()?;
    let Some(reserved) = reserved else {
        return Ok(());
    };
    let charged = charge(reserved, value, code);
    // A settled flow call needs its input no more, and nothing else removes it.
    // The row of a program's call never had it; retention clears those that
    // older builds wrote.
    tx.execute("UPDATE classify_costs SET charged=?4,args=CASE kind WHEN 'flow' THEN '{}' ELSE args END WHERE kind=?1 AND run_id=?2 AND position=?3 AND charged IS NULL",
        params![kind,run,position,charged])?;
    Ok(())
}

/// Charges a program's call nothing, because it provably never ran. A call that
/// was already charged keeps its charge.
pub(crate) fn settle_never_ran(
    tx: &Transaction<'_>,
    run: &str,
    position: u64,
) -> crate::Result<()> {
    tx.execute(
        "UPDATE classify_costs SET charged=0 WHERE kind='program' AND run_id=?1 AND position=?2 AND charged IS NULL",
        params![run, crate::store::sqlite_integer(position)?],
    )?;
    Ok(())
}

pub(crate) fn charge(reserved: f64, value: Option<&Value>, code: Option<&str>) -> f64 {
    let code = code.or_else(|| value.and_then(|v| v["errorCode"].as_str()));
    let value = value.map(|v| v.get("structuredContent").unwrap_or(v));
    match code {
        // A reply that names a code is a refusal: its producer says what the
        // call spent.
        Some(code) => refused_charge(code, value.and_then(|v| v.get("detail")), reserved),
        // A success: charge the cost it measured.
        None => value
            .and_then(|v| v["cost_usd"].as_f64())
            .filter(|v| v.is_finite() && *v >= 0.0)
            .unwrap_or(reserved),
    }
}

/// Host rejections use `code`, whereas successful model envelopes may use
/// `errorCode`. Only a rejected settlement makes a plain `code` a refusal.
pub(crate) fn refusal_code(settlement: basal_proto::Settlement, value: &Value) -> Option<&str> {
    (settlement == basal_proto::Settlement::Rejected)
        .then(|| value["code"].as_str())
        .flatten()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn migrated() -> Connection {
        let conn = crate::sqlite::open_in_memory().unwrap();
        for migration in crate::schema::MIGRATIONS {
            conn.execute_batch(migration.statements).unwrap();
        }
        conn
    }

    fn charged_after_settle(conn: &mut Connection, position: u64, code: &str) -> f64 {
        settle_reply(conn, position, None, Some(code))
    }

    fn settle_reply(
        conn: &mut Connection,
        position: u64,
        value: Option<&Value>,
        code: Option<&str>,
    ) -> f64 {
        let sql_position = i64::try_from(position).unwrap();
        conn.execute(
            "INSERT INTO classify_costs(kind,run_id,position,flow_id,created_at,reserved,args) VALUES ('program','r',?1,NULL,0,0.10,'{}')",
            params![sql_position],
        )
        .unwrap();
        let tx = conn.transaction().unwrap();
        settle(&tx, "program", "r", position, value, code).unwrap();
        tx.commit().unwrap();
        conn.query_row(
            "SELECT charged FROM classify_costs WHERE kind='program' AND run_id='r' AND position=?1",
            params![sql_position],
            |row| row.get(0),
        )
        .unwrap()
    }

    #[test]
    fn pre_provider_refusals_are_free_while_uncertain_ones_keep_the_reservation() {
        let mut conn = migrated();
        // A couple of the newly listed Broca codes: no provider call was made.
        assert_eq!(
            charged_after_settle(&mut conn, 0, "parent_scope_pending"),
            0.0
        );
        assert_eq!(
            charged_after_settle(&mut conn, 1, "tool_schema_changed"),
            0.0
        );
        // These may have reached the provider, so the reservation is kept.
        assert_eq!(charged_after_settle(&mut conn, 2, "provider_error"), 0.10);
        assert_eq!(
            charged_after_settle(&mut conn, 3, "batch_in_progress"),
            0.10
        );
    }

    /// The refusal codes basal itself raises stay free without a spend marker.
    #[test]
    fn basal_refusals_carry_no_spend_marker_yet_charge_nothing() {
        let mut conn = migrated();
        for (position, code) in ["tool_unavailable", "denied", "cancelled"]
            .into_iter()
            .enumerate()
        {
            let reply = json!({"code": code, "message": "refused by basal"});
            assert_eq!(
                settle_reply(&mut conn, position as u64, Some(&reply), Some(code)),
                0.0,
                "{code}"
            );
        }
    }

    #[test]
    fn a_success_charges_the_cost_it_measured() {
        let mut conn = migrated();
        let reply = json!({"structuredContent": {"cost_usd": 0.0004}});
        assert_eq!(settle_reply(&mut conn, 0, Some(&reply), None), 0.0004);
    }

    /// Every published refusal-spend case, settled as basal would settle it.
    /// A valid marker decides the charge on its own: a free-listed code still
    /// pays a measured cost, and an unlisted one is still free when marked
    /// `no_spend`. A malformed marker is charged the reservation.
    #[test]
    fn every_refusal_spend_vector_settles_by_its_marker() {
        let document: Value = serde_json::from_str(include_str!(
            "../../../test-vectors/llm-tools-v1/refusal-spend.json"
        ))
        .unwrap();
        let cases = document["cases"].as_array().unwrap();
        assert_eq!(cases.len(), 14, "the published vector set changed size");
        let mut conn = migrated();
        for (position, case) in cases.iter().enumerate() {
            let name = case["name"].as_str().unwrap();
            let value = &case["value"];
            let code = value["code"].as_str().unwrap();
            // What basal charges before it looks at any spend marker.
            let by_code = if FREE_REFUSAL_CODES.contains(&code) {
                0.0
            } else {
                0.10
            };
            let charged = settle_reply(&mut conn, position as u64, Some(value), Some(code));
            assert_eq!(
                charged,
                match case["expect"]["spend"].as_str() {
                    Some("measured") => case["expect"]["cost_usd"].as_f64().unwrap(),
                    Some("charge_ceiling") => 0.10,
                    Some("no_spend") => 0.0,
                    // No marker: the code alone decides, as it always has.
                    Some("undeclared") => by_code,
                    // A malformed marker can't be proven free.
                    None => 0.10,
                    Some(other) => panic!("{name}: unknown spend {other}"),
                },
                "{name}"
            );
        }
    }

    /// An older producer marks no spend at all, so the code alone decides.
    #[test]
    fn an_undeclared_free_list_refusal_charges_nothing() {
        let mut conn = migrated();
        let reply = json!({"code": "scope_required", "message": "scope required"});
        assert_eq!(
            settle_reply(&mut conn, 0, Some(&reply), Some("scope_required")),
            0.0
        );
    }

    #[test]
    fn an_undeclared_unlisted_refusal_charges_the_reservation() {
        let mut conn = migrated();
        let reply = json!({"code": "provider_error", "message": "provider failed"});
        assert_eq!(
            settle_reply(&mut conn, 0, Some(&reply), Some("provider_error")),
            0.10
        );
    }
}
