//! Store lost grant references and disable evidence. Read existing permissions
//! on Basal's configured flow routes, and resume only the lost-grant pause
//! when permission returns; this module never grants provider access.
use basal_host::flow_refusal::FlowRefusal;
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::restore_at_rest::home_wait;
use crate::serving_install::{self, ServingInstall};
use crate::{CoreError, Result, Runtime, install};

const RETRY_MS: i64 = 1_000;
const RETRY_MAX_MS: i64 = 60_000;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Retirement {
    pub agent_id: Option<String>,
    pub agent_reference: Option<String>,
    pub provider: String,
    pub action: String,
    pub at_ms: i64,
}

/// The agent that owns the refused call's flow, if an agent does: the run's
/// install author, else the flow's owner. The operator and unverified local
/// authors are not agents.
fn retirement_owner(
    conn: &Connection,
    request: &basal_host::CallRequest,
    _staged: bool,
) -> Result<Option<String>> {
    let run_author: Option<String> = conn.query_row("SELECT i.author FROM installs i JOIN run_identities r ON r.flow_id=i.flow_id AND r.flow_version=i.version WHERE r.run_id=?1", [&request.run_id], |r| r.get(0),).optional()?;
    let flow = install::flow(conn, &request.flow_id)?;
    Ok(run_author
        .or_else(|| flow.and_then(|f| f.owner))
        .filter(|o| o != crate::decisions::OPERATOR_ACTOR && o != "local:unverified"))
}

fn retirement_lookup_for(
    conn: &Connection,
    request: &basal_host::CallRequest,
    staged: bool,
) -> Result<Option<String>> {
    if retirement_owner(conn, request, staged)?.is_some() {
        return Ok(None);
    }
    // Unparseable arguments are reported by `record_retirement` itself.
    let args: Option<Value> = serde_json::from_str(request.args.as_str()).ok();
    Ok(args.and_then(|a| a["agent"].as_str().map(str::to_owned)))
}

/// The stable id of `target`, as a best-effort retirement label. `None` when
/// there is no target, when the registry answered without it, or when the
/// registry could not be read. The registry is read over the network, so
/// callers must not hold the store's write transaction while calling this.
pub(crate) fn retirement_label(
    catalog: &dyn basal_host::Catalog,
    target: Option<&str>,
) -> Option<String> {
    match catalog.agent_id(target?) {
        Ok(Some(id)) => Some(id),
        Ok(None) | Err(_) => None,
    }
}

pub(crate) fn record_retirement_staged(
    tx: &Transaction,
    request: &basal_host::CallRequest,
    refusal: &FlowRefusal,
    now: i64,
    target_id: Option<&str>,
) -> Result<()> {
    record_retirement_for(tx, request, refusal, now, target_id, true)
}

fn record_retirement_for(
    tx: &Transaction,
    request: &basal_host::CallRequest,
    refusal: &FlowRefusal,
    now: i64,
    target_id: Option<&str>,
    staged: bool,
) -> Result<()> {
    let owner = retirement_owner(tx, request, staged)?;
    let args: Value = serde_json::from_str(request.args.as_str())
        .map_err(|e| CoreError::Corrupt(e.to_string()))?;
    let target = args["agent"].as_str().map(str::to_owned);
    // An agent_retired refusal need not name the retired agent. Agent-owned
    // flows can target only their author; global sink/facts intents carry
    // their recipient in the agent argument. The stable id is a best-effort
    // label here: when the registry could not be read, did not know the
    // reference, or was not consulted because the flow had an agent owner
    // when it was read before this transaction, the reference itself is
    // recorded instead. The owner is read again here, so an owner present
    // now always labels the retirement.
    let agent_id = owner.or_else(|| {
        target
            .as_deref()
            .map(|t| target_id.map_or_else(|| t.to_owned(), str::to_owned))
    });
    let retirement = Retirement {
        agent_id,
        agent_reference: target,
        provider: refusal.provider.clone(),
        action: refusal.action.clone(),
        at_ms: now,
    };
    crate::restore_at_rest::customs::displace_attempt(tx, &request.flow_id, now)?;
    tx.execute(
        "UPDATE flows SET agent_retirement=?2 WHERE flow_id=?1",
        params![
            request.flow_id,
            serde_json::to_string(&retirement).map_err(|e| CoreError::Invalid(e.to_string()))?
        ],
    )?;
    tx.execute("UPDATE flow_grant_losses SET state='cleared',revision=revision+1 WHERE flow_id=?1 AND state='polling'", [&request.flow_id])?;
    crate::decisions::close_stale_grants(tx, &request.flow_id, now)?;
    Ok(())
}

/// Stable ids of manifest agent targets, keyed by the reference the manifest
/// names. Only references the registry answered with an id are present.
pub(crate) type ResolvedAgents = std::collections::BTreeMap<String, String>;

/// The manifest targets of `flow_id` at `version` whose registry ids
/// [`retirement_cleared_by`] may need: none unless the flow records a
/// retirement of a known agent, and never `$self` or a reference already
/// equal to the retired agent. Read-only, so approval can resolve them
/// before its write transaction.
pub(crate) fn retirement_lookups(
    conn: &Connection,
    flow_id: &str,
    version: u32,
) -> Result<Vec<String>> {
    let body: Option<String> = conn
        .query_row(
            "SELECT agent_retirement FROM flows WHERE flow_id=?1",
            [flow_id],
            |r| r.get::<_, Option<String>>(0),
        )
        .optional()?
        .flatten();
    // A retirement that cannot be decoded, or a manifest that is missing or
    // cannot be parsed, needs no lookups: the approval's own transaction
    // reports those errors.
    let Some(retirement) = body.and_then(|b| serde_json::from_str::<Retirement>(&b).ok()) else {
        return Ok(Vec::new());
    };
    let Some(retired) = retirement.agent_id.as_deref() else {
        return Ok(Vec::new());
    };
    let manifest: Option<String> = conn
        .query_row(
            "SELECT manifest FROM installs WHERE flow_id=?1 AND version=?2",
            params![flow_id, version],
            |r| r.get(0),
        )
        .optional()?;
    let Some(manifest) = manifest.and_then(|m| crate::Manifest::parse_stored(&m).ok()) else {
        return Ok(Vec::new());
    };
    let mut targets: Vec<String> = manifest
        .agents()
        .into_iter()
        .map(|(_, target)| target)
        .filter(|t| {
            *t != "$self" && *t != retired && retirement.agent_reference.as_deref() != Some(*t)
        })
        .map(str::to_owned)
        .collect();
    targets.sort();
    targets.dedup();
    Ok(targets)
}

/// Resolves `targets` in the agent registry, keeping only references it
/// answered with an id. A failed registry read leaves its reference out, so
/// [`retirement_cleared_by`] cannot use it to clear a retirement. The
/// registry is read over the network, so callers must not hold the store's
/// write transaction while calling this.
pub(crate) fn resolve_agents(
    catalog: &dyn basal_host::Catalog,
    targets: &[String],
) -> ResolvedAgents {
    targets
        .iter()
        .filter_map(|target| match catalog.agent_id(target) {
            Ok(Some(id)) => Some((target.clone(), id)),
            Ok(None) | Err(_) => None,
        })
        .collect()
}

/// Whether approving `manifest` by `author` clears the flow's recorded
/// retirement. `resolved` holds registry ids read before this transaction
/// (see [`retirement_lookups`] and [`resolve_agents`]). Every check uses
/// the retirement as stored now, so a retirement recorded or changed after
/// those reads can only find a reference missing from `resolved`, and a
/// missing reference never clears anything.
pub(crate) fn retirement_cleared_by(
    tx: &Transaction,
    flow_id: &str,
    author: &str,
    manifest: &str,
    resolved: &ResolvedAgents,
) -> Result<bool> {
    let body: Option<String> = tx.query_row(
        "SELECT agent_retirement FROM flows WHERE flow_id=?1",
        [flow_id],
        |r| r.get(0),
    )?;
    let Some(body) = body else { return Ok(false) };
    let retirement: Retirement =
        serde_json::from_str(&body).map_err(|e| CoreError::Corrupt(e.to_string()))?;
    let Some(retired) = retirement.agent_id.as_deref() else {
        return Ok(false);
    };
    let manifest =
        crate::Manifest::parse_stored(manifest).map_err(|e| CoreError::Corrupt(e.to_string()))?;
    let agent_owned = author != crate::decisions::OPERATOR_ACTOR && author != "local:unverified";
    let different_owner = !agent_owned || author != retired;
    let no_target = manifest.agents().into_iter().all(|(_, target)| {
        if target == retired || retirement.agent_reference.as_deref() == Some(target) {
            return false;
        }
        if target == "$self" {
            return agent_owned && author != retired;
        }
        // A target alias missing from the catalog, a registry that could not
        // be read, or a reference not resolved before this transaction
        // cannot prove that the new manifest no longer involves the retired
        // recipient.
        resolved.get(target).is_some_and(|id| id != retired)
    });
    Ok(different_owner && no_target)
}

/// One stable subject for a future operator decision. Repeated losses update
/// this row and revision rather than creating a second subject for the grant.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GrantLoss {
    pub flow_id: String,
    pub provider: String,
    pub grant: String,
    pub grant_label: String,
    pub echoable: bool,
    pub run_id: String,
    pub version: u32,
    pub revision: i64,
    pub state: String,
    pub failures: u32,
    pub next_poll_at_ms: i64,
    pub lost_at_ms: i64,
}

impl GrantLoss {
    fn poll_due(&self, now: i64) -> bool {
        let longest = std::time::Duration::from_millis(RETRY_MAX_MS.unsigned_abs());
        crate::clock::timer_due(self.next_poll_at_ms, now, longest)
    }
}

/// Strings remain byte-for-byte opaque. Structured references use recursively
/// sorted object keys and compact JSON, independent of map insertion order.
pub fn grant_key(grant: &Value) -> Result<(String, bool)> {
    fn sorted(value: &Value) -> Value {
        match value {
            Value::Object(object) => {
                let ordered: std::collections::BTreeMap<_, _> = object
                    .iter()
                    .map(|(key, value)| (key.clone(), sorted(value)))
                    .collect();
                Value::Object(ordered.into_iter().collect())
            }
            Value::Array(items) => Value::Array(items.iter().map(sorted).collect()),
            other => other.clone(),
        }
    }
    let bytes = match grant {
        Value::String(text) => text.clone(),
        other => {
            serde_json::to_string(&sorted(other)).map_err(|e| CoreError::Invalid(e.to_string()))?
        }
    };
    if bytes.len() > 4096 {
        Ok((blake3::hash(bytes.as_bytes()).to_hex().to_string(), false))
    } else {
        Ok((bytes, true))
    }
}

/// Stops the flow because a call of `run_id` was refused for a permission that
/// is gone, and starts to check for that permission.
///
/// Returns false and changes nothing if the run's version doesn't serve any
/// more. Such a run goes on after an update, on the access of its own version.
/// Its refusal says nothing about the version that replaced it, and nothing
/// would turn that one on again: the checks only cover the serving version.
pub(crate) fn record_staged(
    tx: &Transaction,
    flow_id: &str,
    run_id: &str,
    refusal: &FlowRefusal,
    now: i64,
) -> Result<bool> {
    let version: u32 = tx.query_row(
        "SELECT flow_version FROM run_identities WHERE run_id=?1",
        [run_id],
        |r| r.get(0),
    )?;
    let serving = install::flow(tx, flow_id)?.and_then(|flow| flow.approved_version);
    if serving != Some(version) {
        return Ok(false);
    }
    record_version(tx, flow_id, run_id, refusal, now, version)?;
    Ok(true)
}

fn record_version(
    tx: &Transaction,
    flow_id: &str,
    run_id: &str,
    refusal: &FlowRefusal,
    now: i64,
    version: u32,
) -> Result<()> {
    let (grant, label) = refusal.lost_grant().map_err(CoreError::Invalid)?;
    let (key, echoable) = grant_key(grant)?;
    tx.execute(
        "INSERT INTO flow_grant_losses(flow_id,provider,grant_key,grant_label,echoable,run_id,version,state,next_poll_at,lost_at) \
         VALUES (?1,?2,?3,?4,?5,?6,?7,'polling',?8,?8) \
         ON CONFLICT(flow_id,provider,grant_key) DO UPDATE SET grant_label=excluded.grant_label,echoable=excluded.echoable, \
         run_id=excluded.run_id,version=excluded.version,revision=revision+1,state='polling',failures=0,next_poll_at=excluded.next_poll_at,lost_at=excluded.lost_at",
        params![flow_id, refusal.provider, key, label, echoable, run_id, version, now],
    )?;
    install::disable(tx, flow_id, &install::Actor::Core, "grant_lost", now)
        .map_err(|e| CoreError::Invalid(e.to_string()))?;
    if echoable {
        let loss = losses(tx, Some(flow_id))?
            .into_iter()
            .find(|loss| loss.provider == refusal.provider && loss.grant == key)
            .expect("loss inserted in this transaction");
        crate::decisions::record_grant_loss(tx, &loss)?;
    }
    Ok(())
}

pub fn losses(conn: &Connection, flow_id: Option<&str>) -> Result<Vec<GrantLoss>> {
    read_losses(conn, "?1 IS NULL OR flow_id=?1", [flow_id])
}

/// The losses whose permission is still checked for. The settled ones stay
/// stored, one for each permission a flow ever lost.
fn polling_losses(conn: &Connection) -> Result<Vec<GrantLoss>> {
    read_losses(conn, "state='polling'", [])
}

/// The losses that still stop a flow, for each flow in a JSON array of flow
/// ids. A flow without any is left out.
pub fn open_losses_of(
    conn: &Connection,
    flows: &str,
) -> Result<std::collections::BTreeMap<String, Vec<GrantLoss>>> {
    let mut open = std::collections::BTreeMap::<_, Vec<_>>::new();
    let filter = "state IN ('polling','stopped') AND flow_id IN (SELECT value FROM json_each(?1))";
    for loss in read_losses(conn, filter, [flows])? {
        open.entry(loss.flow_id.clone()).or_default().push(loss);
    }
    Ok(open)
}

fn read_losses(
    conn: &Connection,
    filter: &str,
    params: impl rusqlite::Params,
) -> Result<Vec<GrantLoss>> {
    let mut stmt = conn.prepare_cached(&format!("SELECT flow_id,provider,grant_key,grant_label,echoable,run_id,version,revision,state,failures,next_poll_at,lost_at \
        FROM flow_grant_losses WHERE ({filter}) ORDER BY flow_id,provider,grant_key"))?;
    Ok(stmt
        .query_map(params, |r| {
            Ok(GrantLoss {
                flow_id: r.get(0)?,
                provider: r.get(1)?,
                grant: r.get(2)?,
                grant_label: r.get(3)?,
                echoable: r.get(4)?,
                run_id: r.get(5)?,
                version: r.get(6)?,
                revision: r.get(7)?,
                state: r.get(8)?,
                failures: r.get(9)?,
                next_poll_at_ms: r.get(10)?,
                lost_at_ms: r.get(11)?,
            })
        })?
        .collect::<rusqlite::Result<_>>()?)
}

pub(crate) fn clear(tx: &Transaction, flow_id: &str, now: i64) -> Result<()> {
    clear_catalog_check_pause(tx, flow_id)?;
    tx.execute("UPDATE flow_grant_losses SET state='cleared',revision=revision+1 WHERE flow_id=?1 AND state IN ('polling','stopped')", [flow_id])?;
    // Deferred calls belong to actors. staged_startable observes the enabled
    // flow and advances grant-absence retry times outside the SQLite lock.
    crate::decisions::close_stale_grants(tx, flow_id, now)?;
    Ok(())
}

const CATALOG_CHECK_PAUSE: &str = "catalog.check.pause:";

#[derive(Clone, Copy)]
pub(crate) enum CopyReconciliation {
    Ordinary,
    CatalogConfirmation,
}

fn clear_catalog_check_pause(tx: &Transaction, flow_id: &str) -> Result<()> {
    tx.execute(
        "DELETE FROM meta WHERE key=?1 || ?2",
        params![CATALOG_CHECK_PAUSE, flow_id],
    )?;
    Ok(())
}

pub(crate) fn copy_reconciled(
    tx: &Transaction,
    flow: &str,
    now: i64,
    reason: CopyReconciliation,
) -> Result<()> {
    match reason {
        CopyReconciliation::Ordinary => {
            clear_catalog_check_pause(tx, flow)?;
            resume_under_new_approval(tx, flow, now)?;
        }
        CopyReconciliation::CatalogConfirmation => {
            // Confirmation can change the approved version without a new
            // approval. Keep its old permission pause across a restart or the
            // end of a move hold, but only for this exact replacement.
            tx.execute(
                "INSERT OR REPLACE INTO meta(key,value)
                 SELECT ?2 || f.flow_id, f.approved_version || ':' || COALESCE((
                    SELECT MAX(h.seq) FROM catalog_copy_history h WHERE h.flow_id=f.flow_id),0)
                    || ':' || c.serving_install_id
                 FROM flows f JOIN catalog_copies c USING(flow_id)
                 WHERE f.flow_id=?1 AND f.state='disabled'
                   AND f.disabled_by IN (?3,?4) AND f.disabled_reason='grant_lost'",
                params![
                    flow,
                    CATALOG_CHECK_PAUSE,
                    install::BASAL_ACTOR,
                    install::CORE_ACTOR
                ],
            )?;
        }
    }
    Ok(())
}

/// Turns a flow on again when another version starts to serve it, or when it is
/// approved on the computer it moved to, if a lost permission is all that keeps
/// it off. The checks for a lost permission end when another version is approved,
/// and don't move, so after them nothing would end the pause.
/// If the permission is still missing, the first refused call pauses the flow
/// again. The flow stays off if a person stopped it, or answered "Keep
/// disabled" about the loss.
pub(crate) fn resume_under_new_approval(tx: &Transaction, flow_id: &str, now: i64) -> Result<bool> {
    if home_wait::blocks_execution(tx, flow_id)? {
        return Ok(false);
    }
    let paused_by_loss: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM flows WHERE flow_id=?1 AND state='disabled'
                AND disabled_by IN (?2,?3) AND disabled_reason='grant_lost' AND agent_retirement IS NULL)
            AND NOT EXISTS(SELECT 1 FROM flow_grant_losses WHERE flow_id=?1 AND state='stopped')",
        params![flow_id, install::BASAL_ACTOR, install::CORE_ACTOR],
        |r| r.get(0),
    )?;
    if !paused_by_loss
        || crate::standing::serving_current(tx, flow_id)?.is_some_and(|row| {
            row.held
                && matches!(
                    row.source,
                    crate::standing::Source::CatalogCopy | crate::standing::Source::CatalogTemplate
                )
        })
    {
        return Ok(false);
    }
    install::enable(tx, flow_id, now).map_err(|e| CoreError::Invalid(e.to_string()))?;
    Ok(true)
}

/// The flows that a lost permission keeps off although another version than the
/// one that lost it serves now, and nothing checks for a permission of that one.
/// If the checks were stopped instead of ended, the flow stays off. With
/// `only_flow`, only that flow, and with `only_agent`, only the flows of that
/// agent. Earlier builds stopped the whole flow when a run of a replaced version
/// was refused, and kept the stop when a new version was approved. They ended the
/// checks in both cases, so nothing would turn the flow on again. The flows of an
/// agent that is being moved or is archived are left out, because their rows must
/// not change.
fn stopped_for_a_replaced_version(
    conn: &Connection,
    only_flow: Option<&str>,
    only_agent: Option<&str>,
) -> Result<Vec<String>> {
    // Starts from the losses, because there are far fewer of them than flows.
    Ok(conn
        .prepare(&format!(
            "SELECT DISTINCT l.flow_id
             FROM flow_grant_losses l CROSS JOIN flows f USING(flow_id)
             WHERE l.version<>f.approved_version AND f.state='disabled'
               AND f.disabled_by IN (?1,?2) AND f.disabled_reason='grant_lost'
               AND f.agent_retirement IS NULL AND f.removed=0
                AND (?3 IS NULL OR l.flow_id=?3) AND {} AND NOT {}
               AND (?4 IS NULL OR EXISTS(SELECT 1 FROM agent_move_flow_agents a
                   WHERE a.flow_id=l.flow_id AND a.agent_id=?4))
                AND NOT EXISTS(SELECT 1 FROM flow_grant_losses o WHERE o.flow_id=l.flow_id
                    AND (o.state='stopped' OR o.state='polling' AND o.version=f.approved_version))
                AND NOT EXISTS(SELECT 1 FROM meta m JOIN catalog_copies c ON c.flow_id=f.flow_id
                    WHERE m.key=?5 || f.flow_id
                    AND m.value=f.approved_version || ':' || COALESCE((
                       SELECT MAX(h.seq) FROM catalog_copy_history h WHERE h.flow_id=f.flow_id),0)
                       || ':' || c.serving_install_id)
              ORDER BY l.flow_id",
            crate::agent_move::not_held("l.flow_id"),
            home_wait::blocks_execution_sql("l.flow_id")
        ))?
        .query_map(
            params![
                install::BASAL_ACTOR,
                install::CORE_ACTOR,
                only_flow,
                only_agent,
                CATALOG_CHECK_PAUSE,
            ],
            |r| r.get(0),
        )?
        .collect::<rusqlite::Result<_>>()?)
}

/// Turns on the flows of [`stopped_for_a_replaced_version`]. If the permission is
/// still missing, the first refused call stops the flow again, and that stop has
/// checks that can end it. Returns whether there was such a flow. The start does
/// this for every agent without a hold, and the end of a hold for its agent, each
/// time after [`keep_disabled`].
pub(crate) fn resume_replaced_versions(
    tx: &Transaction,
    only_flow: Option<&str>,
    only_agent: Option<&str>,
    now: i64,
) -> Result<bool> {
    let flows = stopped_for_a_replaced_version(tx, only_flow, only_agent)?;
    let mut resumed = false;
    for flow in flows {
        match resume_under_new_approval(tx, &flow, now) {
            // One flow with unreadable data must not keep Basal from starting, or
            // from checking the permissions of the others.
            Ok(recovered) => resumed |= recovered,
            Err(CoreError::Corrupt(_) | CoreError::Invalid(_)) => {}
            Err(error) => return Err(error),
        }
    }
    Ok(resumed)
}

/// The flows that stay off because a person answered "Keep disabled" to a build
/// that only ended the checks for the permission. Such a flow still counts as
/// stopped by Basal, so an update or a move could turn it on again. With
/// `only_agent`, only the flows of that agent. The flows of an agent that is
/// being moved or is archived are left out, because their rows must not change.
fn kept_disabled_before(conn: &Connection, only_agent: Option<&str>) -> Result<Vec<String>> {
    // Starts from the losses, because there are far fewer of them than flows.
    let stopped: Vec<(String, String, String, i64)> = conn
        .prepare(&format!(
            "SELECT l.flow_id,l.provider,l.grant_key,l.revision
             FROM flow_grant_losses l CROSS JOIN flows f USING(flow_id)
             WHERE l.state='stopped' AND f.state='disabled' AND f.disabled_by IN (?1,?2)
               AND f.disabled_reason='grant_lost' AND {}
               AND (?3 IS NULL OR EXISTS(SELECT 1 FROM agent_move_flow_agents a
                   WHERE a.flow_id=l.flow_id AND a.agent_id=?3))
             ORDER BY l.flow_id",
            crate::agent_move::not_held("l.flow_id")
        ))?
        .query_map(
            params![install::BASAL_ACTOR, install::CORE_ACTOR, only_agent],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )?
        .collect::<rusqlite::Result<_>>()?;
    let mut flows = Vec::new();
    for (flow, provider, grant, revision) in stopped {
        // The answer ended the checks, which counted the revision up by one. A
        // card about an earlier loss of the same permission has a lower number.
        let declined: bool = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM decision_cards
                WHERE dedup_key=?1 AND instance=?2 AND state='declined')",
            params![
                crate::decisions::grant_lost_key(&flow, &provider, &grant),
                revision - 1
            ],
            |r| r.get(0),
        )?;
        if declined && !flows.contains(&flow) {
            flows.push(flow);
        }
    }
    Ok(flows)
}

/// Records the operator's stop for each flow of [`kept_disabled_before`], as the
/// answer itself does now. Afterwards that function finds nothing more, because
/// the flow is no longer stopped by Basal. The start does this for every agent
/// without a hold, and the end of a hold for its agent.
pub(crate) fn keep_disabled(tx: &Transaction, only_agent: Option<&str>, now: i64) -> Result<()> {
    for flow in kept_disabled_before(tx, only_agent)? {
        let operator = install::Actor::Operator("operator".into());
        install::disable(tx, &flow, &operator, "grant_lost", now)
            .map_err(|e| CoreError::Invalid(e.to_string()))?;
    }
    Ok(())
}

pub(crate) fn has_polling(conn: &Connection, flow_id: &str) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM flow_grant_losses WHERE flow_id=?1 AND state='polling')",
        [flow_id],
        |r| r.get(0),
    )?)
}

pub(crate) fn stop_polling(
    tx: &Transaction,
    flow_id: &str,
    provider: &str,
    grant: &str,
) -> Result<bool> {
    Ok(tx.execute("UPDATE flow_grant_losses SET state='stopped',revision=revision+1 WHERE flow_id=?1 AND provider=?2 AND grant_key=?3 AND state='polling'", params![flow_id,provider,grant])? > 0)
}

pub(crate) fn check_now(
    tx: &Transaction,
    flow_id: &str,
    provider: &str,
    grant: &str,
    now: i64,
) -> Result<bool> {
    Ok(tx.execute("UPDATE flow_grant_losses SET next_poll_at=?4 WHERE flow_id=?1 AND provider=?2 AND grant_key=?3 AND state='polling' AND echoable=1", params![flow_id,provider,grant,now])? > 0)
}

pub(crate) fn eligible(conn: &Connection, loss: &GrantLoss) -> Result<bool> {
    let Some(flow) = install::flow(conn, &loss.flow_id)? else {
        return Ok(false);
    };
    let retired: bool = conn.query_row(
        "SELECT agent_retirement IS NOT NULL FROM flows WHERE flow_id=?1",
        [&loss.flow_id],
        |r| r.get(0),
    )?;
    Ok(flow.approved_version == Some(loss.version)
        && !retired
        && !crate::packages::removed(conn, &loss.flow_id)?
        && install::revocation(conn, &loss.flow_id, loss.version)?.is_none())
}

impl Runtime {
    /// [`keep_disabled`] for a start. It writes only if there is such a flow.
    pub(crate) fn keep_disabled_after_update(&self) -> Result<()> {
        if self
            .store()
            .read(|conn| kept_disabled_before(conn, None))?
            .is_empty()
        {
            return Ok(());
        }
        let now = self.config.clock.now_ms();
        self.store().write(|tx| keep_disabled(tx, None, now))
    }

    /// [`resume_replaced_versions`] for a start. It has to come after
    /// [`Self::keep_disabled_after_update`], which turns the answers "Keep
    /// disabled" into stops of the person. It writes only if there is such a flow.
    pub(crate) fn resume_replaced_versions_after_update(&self) -> Result<()> {
        if self
            .store()
            .read(|conn| stopped_for_a_replaced_version(conn, None, None))?
            .is_empty()
        {
            return Ok(());
        }
        let now = self.config.clock.now_ms();
        self.store()
            .write(|tx| resume_replaced_versions(tx, None, None, now))?;
        Ok(())
    }

    /// The best-effort stable id labelling an agent_retired refusal of
    /// `request`, resolved before the write transaction that records it so
    /// the registry's network read never holds the store's writer. A failed
    /// store read only costs the label its resolution, as a failed registry
    /// read does; the recording transaction reports store failures itself.
    pub(crate) fn retirement_target_id(&self, request: &basal_host::CallRequest) -> Option<String> {
        let target = self
            .store()
            .read(|c| retirement_lookup_for(c, request, true))
            .ok()
            .flatten();
        retirement_label(self.shared.catalog.as_ref(), target.as_deref())
    }

    /// Read all stored grant losses, including their latest identity, revision
    /// and restoration state, without performing a permission check.
    pub fn grant_losses(&self) -> Result<Vec<GrantLoss>> {
        self.store().read(|conn| losses(conn, None))
    }

    /// Stop restoration without granting anything or enabling the flow.
    pub fn stop_grant_polling(&self, flow_id: &str, provider: &str, grant: &str) -> Result<bool> {
        let changed = self.store().write(|tx| {
            let changed = stop_polling(tx, flow_id, provider, grant)?;
            crate::decisions::close_stale_grants(tx, flow_id, self.config.clock.now_ms())?;
            Ok(changed)
        })?;
        self.shared.signal.bump();
        Ok(changed)
    }

    /// Schedule a read now; a stopped subject stays stopped until explicit enable.
    pub fn check_grant_now(&self, flow_id: &str, provider: &str, grant: &str) -> Result<bool> {
        let changed = self
            .store()
            .write(|tx| check_now(tx, flow_id, provider, grant, self.config.clock.now_ms()))?;
        self.shared.signal.bump();
        Ok(changed)
    }

    /// One deterministic maintenance pass. Claim each read's next timer before
    /// leaving the store, so concurrent passes cannot hammer the provider.
    pub fn poll_lost_grants(&self) -> Result<usize> {
        let now = self.config.clock.now_ms();
        let pending = self.store().read(|c| {
            for loss in polling_losses(c)? {
                if !eligible(c, &loss)?
                    || (loss.echoable
                        && loss.poll_due(now)
                        && !home_wait::blocks_execution(c, &loss.flow_id)?)
                {
                    return Ok(true);
                }
            }
            Ok(false)
        })?;
        if !pending {
            return Ok(0);
        }
        let mut resumed = false;
        let due = self.store().write(|tx| {
            let mut due = Vec::new();
            for loss in polling_losses(tx)? {
                if !eligible(tx, &loss)? {
                    tx.execute("UPDATE flow_grant_losses SET state='cleared',revision=revision+1 WHERE flow_id=?1 AND provider=?2 AND grant_key=?3", params![loss.flow_id,loss.provider,loss.grant])?;
                    crate::decisions::close_stale_grants(tx, &loss.flow_id, now)?;
                    resumed |= resume_replaced_versions(tx, Some(&loss.flow_id), None, now)?;
                    continue;
                }
                if !loss.echoable || !loss.poll_due(now)
                    || home_wait::blocks_execution(tx, &loss.flow_id)? { continue; }
                let delay = RETRY_MS.saturating_mul(1i64 << loss.failures.min(16)).min(RETRY_MAX_MS);
                tx.execute("UPDATE flow_grant_losses SET failures=MIN(failures+1,4294967295),next_poll_at=?4 WHERE flow_id=?1 AND provider=?2 AND grant_key=?3", params![loss.flow_id,loss.provider,loss.grant,now.saturating_add(delay)])?;
                due.push(loss);
            }
            Ok(due)
        })?;
        if resumed {
            self.shared.signal.bump();
        }
        for loss in &due {
            let Some(asked) = self.probe_grant(loss)? else {
                continue;
            };
            self.store().write(|tx| {
                if !eligible(tx, loss)? || home_wait::blocks_execution(tx, &loss.flow_id)? { return Ok(()); }
                // The answer covers only the install it was asked for. Another
                // one can have replaced it meanwhile, even at the same version.
                if serving_install::current(tx, &loss.flow_id)?.as_ref() != Some(&asked) { return Ok(()); }
                let changed = tx.execute("UPDATE flow_grant_losses SET state='restored' WHERE flow_id=?1 AND provider=?2 AND grant_key=?3 AND revision=?4 AND state='polling'", params![loss.flow_id,loss.provider,loss.grant,loss.revision])?;
                if changed == 0 { return Ok(()); }
                let remaining: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM flow_grant_losses WHERE flow_id=?1 AND state IN ('polling','stopped'))", [&loss.flow_id], |r| r.get(0))?;
                if !remaining && install::flow(tx, &loss.flow_id)?.is_some_and(|f| f.disabled_by.as_deref().is_some_and(install::basal_disable) && f.disabled_reason.as_deref()==Some("grant_lost")) {
                    install::enable(tx, &loss.flow_id, now).map_err(|e| CoreError::Invalid(e.to_string()))?;
                }
                crate::decisions::close_stale_grants(tx, &loss.flow_id, now)?;
                Ok(())
            })?;
            self.shared.signal.bump();
        }
        Ok(due.len())
    }

    /// Asks the provider whether the lost permission is back, and returns the
    /// install it was asked for if so. `None` means not yet: the provider said
    /// no or can't be asked, or no install serves on a registered route.
    fn probe_grant(&self, loss: &GrantLoss) -> Result<Option<ServingInstall>> {
        let (serving, owner) = self.store().read(|c| {
            Ok((
                serving_install::current(c, &loss.flow_id)?,
                install::flow(c, &loss.flow_id)?.and_then(|flow| flow.owner),
            ))
        })?;
        let Some(serving) = serving.filter(|serving| {
            serving.version == loss.version
                && !serving.held
                && !serving.revoked
                && self.shared.host.flow_head_configured(&serving.route)
        }) else {
            return Ok(None);
        };
        let agent = owner.as_deref().filter(|owner| {
            *owner != crate::decisions::OPERATOR_ACTOR && *owner != "local:unverified"
        });
        let restored = self
            .shared
            .host
            .grant_would_ask(
                &loss.flow_id,
                &serving.route,
                agent,
                &loss.provider,
                &loss.grant,
            )
            .unwrap_or(false);
        Ok(restored.then_some(serving))
    }
}

#[cfg(test)]
mod polling_tests {
    use super::*;

    #[test]
    fn polling_losses_are_exactly_the_polled_ones_of_all() {
        let conn = crate::runtime_authorization_regressions::connection();
        conn.execute(
            "INSERT INTO flows(flow_id,created_at) VALUES('b',0),('a',0)",
            [],
        )
        .unwrap();
        for flow in ["b", "a"] {
            for state in ["polling", "stopped", "restored", "cleared"] {
                for echoable in [true, false] {
                    conn.execute(
                        "INSERT INTO flow_grant_losses(flow_id,provider,grant_key,grant_label,echoable,run_id,version,state,next_poll_at,lost_at)
                         VALUES(?1,'plexus',?2,'label',?3,'run',1,?4,5,1)",
                        params![flow, format!("{state}-{echoable}"), echoable, state],
                    )
                    .unwrap();
                }
            }
        }
        let mut all = losses(&conn, None).unwrap();
        assert_eq!(all.len(), 16);
        all.retain(|loss| loss.state == "polling");
        assert_eq!(all.len(), 4);
        assert_eq!(polling_losses(&conn).unwrap(), all);
    }
}
