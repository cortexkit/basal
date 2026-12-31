//! Moving an agent's flows to another computer: basal's store side of
//! `agent-data/v1`, the contract Entorhinal drives when an agent moves.
//!
//! An agent's data here is every flow that belongs to it (its owner, or
//! before any approval the single author of its versions), with their
//! versions, schedules, instances, `kv` state and run history. One move
//! goes through these steps on each side:
//!
//! - **Source.** `prepare` freezes the agent ([`freeze`]): its flows admit
//!   nothing, schedule fires wait and events wait in the backlog. The flows
//!   are encoded ([`encode`]) into a `basal-flows/2` stream (see [`stream`]),
//!   which the module ships through Engram's door. `abort` lifts the freeze
//!   ([`lift`]); `release` turns it into a tombstone ([`release`]), or, when
//!   the agent goes to an archive file, into an archive hold that keeps the
//!   flow rows as they are ([`archive`]).
//! - **Receiver.** `import` decodes and checks the stream into private
//!   staging and writes nothing here. `activate` writes it in one
//!   transaction ([`activate`]), disabled with `disabled_by = 'move'` where
//!   the flow was approved on the source; each such flow waits in
//!   `agent_move_pending` until the same code is approved locally (for a
//!   catalog template, until the catalog has installed it here), and is
//!   then put back in the source's own enable state ([`lift_move`]). Basal
//!   asks for that approval itself, and lets a template instance go on with
//!   another version that this computer has. An instance with a file, folder
//!   or repository among its settings goes on once these settings fit here
//!   (see [`waiting`]). An instance also stops waiting when it is ensured or
//!   instantiated again here at any version this computer approved
//!   ([`lift_reissued`]), because it then runs that version, not the source's.
//!   Catalog copies instead arrive turned off, waiting for a fresh ensure and a
//!   first-use card for the locally installed version.
//!
//! The per-cut checkpoint, the first reply to each state-changing request
//! and the holds are store rows, so every step survives a restart and a
//! repeated request is answered the same way.

mod replacement;
pub mod residence;
pub mod restored_use;
pub mod stream;
pub mod waiting;

use std::collections::{BTreeMap, BTreeSet};

use rusqlite::types::Value as SqlValue;
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

use self::restored_use::State as RestoreUse;
use crate::restore_at_rest::{RESTORE_HOLD, customs, home_wait};
use crate::standing::{self, UNKNOWN_HASH};
use crate::{CoreError, Result, catalog_use, packages::catalog_copies, schedule::SchedulerConfig};
pub use stream::{DecodeError, FORMAT, STREAM_CAP, Staged};

/// How `flows.disabled_by` records a flow that moved in and waits for this
/// computer's approval, and how `removed_by` begins on a tombstoned flow.
pub const MOVE_ACTOR: &str = "move";
// Kept only in the pending row's restore object. The move stream copies only
// its source enable/disable fields, not this computer's approval hold.
pub(crate) const COPIED_PENDING: &str = "copied_pending";
const MOVED_PREFIX: &str = "moved:";
/// `removed_by` of a local flow of the agent that an incoming copy replaced
/// without carrying it: the flow is gone, but not because the agent moved
/// away.
pub const REPLACED: &str = "moved:replaced";
/// `disabled_reason` of the stop that such a flow gets.
pub(crate) const REPLACED_REASON: &str = "replaced_by_move";

/// A SQL condition on a row of `flows`: a person switched the flow off. A move
/// keeps that when it stops the flow itself, because the agent can start the
/// same template here again, and the person's stop then still holds. Stops
/// imposed by restore or replacement belong to the old copy, not the person.
const STOPPED_BY_PERSON: &str = "(state='disabled' AND disabled_by LIKE 'operator:%'
     AND disabled_by NOT IN ('operator:restore','operator:replacement','operator:residence_return'))";

/// A SQL condition: the agent of the flow `flow` is held, by a row of
/// `agent_move_holds` that `which` accepts. `flow` is SQL for a flow id, and
/// `which` a condition on the row, called `hold`.
///
/// This says the same as the view `agent_move_held_flows`, but the view works
/// out the agent of every stored flow before it looks at the holds. There are
/// hardly ever any, and the engine asks this with every pass. So this starts
/// from the holds and looks up no other flow than `flow`.
pub fn held(flow: &str, which: &str) -> String {
    // A flow without an owner belongs to the only author of its versions.
    format!(
        "EXISTS(SELECT 1 FROM agent_move_holds hold CROSS JOIN flows held ON held.flow_id={flow}
           WHERE {which} AND (held.owner=hold.agent_id OR (held.owner IS NULL
             AND EXISTS(SELECT 1 FROM installs own
                        WHERE own.flow_id=held.flow_id AND own.author=hold.agent_id)
             AND NOT EXISTS(SELECT 1 FROM installs other
                            WHERE other.flow_id=held.flow_id AND other.author<>hold.agent_id))))"
    )
}

/// A SQL condition: the agent of the flow `flow` holds no freeze or tombstone.
pub fn not_held(flow: &str) -> String {
    format!("NOT {}", held(flow, "TRUE"))
}

/// The flows that belong to an agent (`?1`), tombstoned ones included.
const AGENT_FLOWS: &str = "SELECT flow_id FROM agent_move_flow_agents WHERE agent_id=?1";

/// The agent's flows that are not a tombstone of an earlier move away.
const LIVE_FLOWS: &str = "SELECT a.flow_id FROM agent_move_flow_agents a JOIN flows f USING(flow_id) \
     WHERE a.agent_id=?1 AND COALESCE(f.removed_by,'') NOT LIKE 'moved:%' AND f.removed_by IS NOT 'catalog'";

/// The agent's live flows (`?1`) that exist nowhere else: each has versions of
/// its own here, and is neither an instance of a template or package nor a copy
/// from the catalog. An instance or copy can be made again from what it was made
/// of.
fn own_flows() -> String {
    format!(
        "SELECT o.flow_id FROM flows o WHERE o.flow_id IN ({LIVE_FLOWS}) AND o.package IS NULL
           AND EXISTS (SELECT 1 FROM installs i WHERE i.flow_id=o.flow_id)
           AND NOT EXISTS (SELECT 1 FROM template_instances t WHERE t.flow_id=o.flow_id)
           AND NOT EXISTS (SELECT 1 FROM catalog_copies c WHERE c.flow_id=o.flow_id)"
    )
}

// First-use intents have no flows row yet. Carry their last ensure generation
// anyway so the receiver can refuse requests that replay it.
fn live_catalog_copies() -> String {
    let residence = residence::hold_sql("agent_move_holds");
    format!(
        "c.agent_id=?1 AND c.removed_by IS NULL
     AND NOT EXISTS (SELECT 1 FROM agent_move_holds WHERE agent_id=?1 AND kind='moved' AND NOT ({residence}))
     AND (NOT EXISTS (SELECT 1 FROM flows WHERE flow_id=c.flow_id)
          OR c.flow_id IN ({LIVE_FLOWS}))"
    )
}

/// Whether an agent's flows may run here.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Hold {
    /// A cut is being taken (`prepare` until `release` or `abort`).
    Frozen { cut_id: String },
    /// The flows live on another computer, `holder`.
    Moved { cut_id: String, holder: String },
    /// The agent was saved to the archive file `archive`, sealed under
    /// `cut_id`, and no computer runs it. Its flow rows stay here exactly as
    /// they were at the cut, frozen, until a restore reopens them ([`reopen`]).
    Archived { cut_id: String, archive: String },
}

pub fn hold(conn: &Connection, agent: &str) -> Result<Option<Hold>> {
    let row: Option<(String, String, Option<String>)> = conn
        .query_row(
            "SELECT kind,cut_id,holder FROM agent_move_holds WHERE agent_id=?1",
            [agent],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    Ok(
        row.map(|(kind, cut_id, holder)| match (kind.as_str(), holder) {
            ("moved", Some(holder)) => Hold::Moved { cut_id, holder },
            ("archived", Some(archive)) => Hold::Archived { cut_id, archive },
            _ => Hold::Frozen { cut_id },
        }),
    )
}

/// Refuses a change to the flows of an agent that is moving or has left. Every
/// op that changes them repeats this check in the transaction that writes: a
/// move can begin after the op was admitted, and a change that commits after
/// the flows were encoded is in neither copy.
pub(crate) fn refuse_held(conn: &Connection, agent: &str) -> Result<()> {
    match hold(conn, agent)? {
        None => Ok(()),
        Some(_) => Err(CoreError::AgentHeld(agent.to_owned())),
    }
}

/// [`refuse_held`] for the agent that `flow_id` belongs to.
pub(crate) fn refuse_held_flow(conn: &Connection, flow_id: &str) -> Result<()> {
    match flow_agent(conn, flow_id)? {
        Some(agent) => refuse_held(conn, &agent),
        None => Ok(()),
    }
}

/// Local removal does not need the home computer. A cut or recorded move
/// still blocks it so removal can't race an export or change the moved copy.
pub fn refuse_agent_removal_while_held(conn: &Connection, agent: &str) -> Result<()> {
    if let Some(held) = hold(conn, agent)?
        && (!residence::is_hold(&held)
            || residence::latest_source_in_progress(conn, agent)?.is_some())
    {
        return Err(CoreError::AgentHeld(agent.to_owned()));
    }
    Ok(())
}

pub fn refuse_removal_while_held(conn: &Connection, flow_id: &str) -> Result<()> {
    if let Some(agent) = flow_agent(conn, flow_id)? {
        refuse_agent_removal_while_held(conn, &agent)?;
    }
    Ok(())
}

fn move_hold(conn: &Connection, agent: &str) -> Result<Option<Hold>> {
    Ok(hold(conn, agent)?.filter(|hold| !residence::is_hold(hold)))
}

/// Whether `flow_id` belongs to an agent that holds a freeze or tombstone.
/// Admission asks this for every trigger, and the common case (no move
/// anywhere) reads only an empty table.
pub fn flow_held(conn: &Connection, flow_id: &str) -> Result<bool> {
    Ok(conn
        .prepare_cached(&format!("SELECT {}", held("?1", "TRUE")))?
        .query_row([flow_id], |r| r.get(0))?)
}

/// Why an agent's flows can't be cut now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Busy {
    /// `run_active` for a run in progress or a planned one that is about to
    /// start, `reconcile_open`, `approval_open` for an install card
    /// still waiting for an answer, or `move_in_progress` when another
    /// cut froze the agent and hasn't been released or aborted.
    pub code: &'static str,
    pub reason: String,
}

/// Whether the agent's flows are in use: a live run, an unsettled
/// obligation or open decision card the operator must settle here first, or
/// an install card still waiting for an answer.
pub fn busy(conn: &Connection, agent: &str) -> Result<Option<Busy>> {
    let live: Option<String> = conn
        .query_row(
            &format!("SELECT flow_id FROM live_runs WHERE flow_id IN ({LIVE_FLOWS}) ORDER BY flow_id LIMIT 1"),
            [agent],
            |r| r.get(0),
        )
        .optional()?;
    if let Some(flow) = live {
        return Ok(Some(Busy {
            code: "run_active",
            reason: format!("flow {flow} has a run in progress"),
        }));
    }
    let open: Option<String> = conn
        .query_row(
            &format!(
                "SELECT flow_id FROM (
                    SELECT r.flow_id FROM obligations o JOIN run_history r USING(run_id) WHERE o.state<>'settled'
                    UNION SELECT flow_id FROM decision_cards WHERE state='open')
                 WHERE flow_id IN ({LIVE_FLOWS}) ORDER BY flow_id LIMIT 1"
            ),
            [agent],
            |r| r.get(0),
        )
        .optional()?;
    Ok(open.map(|flow| Busy {
        code: "reconcile_open",
        reason: format!(
            "flow {flow} has a call outcome or decision the operator must settle on this computer first"
        ),
    })
    .or(waiting_card(conn, agent)?))
}

/// Whether the agent's flows can't be cut now: they are in use ([`busy`]), or a
/// run is already planned. A planned run is in no cut, and the schedule has
/// moved past its time, so the other computer would never make up for it.
pub fn cut_busy(conn: &Connection, agent: &str, now_ms: i64) -> Result<Option<Busy>> {
    match busy(conn, agent)? {
        Some(busy) => Ok(Some(busy)),
        None => planned_run(conn, agent, now_ms),
    }
}

/// A planned run of the agent that this computer would still start. Usually the
/// next pass of the engine does. A held agent's planned runs wait for the end of
/// the hold, so they must not stop the cut that holds it.
fn planned_run(conn: &Connection, agent: &str, now_ms: i64) -> Result<Option<Busy>> {
    if hold(conn, agent)?.is_some() {
        return Ok(None);
    }
    let flows: Vec<String> = {
        let mut stmt = conn.prepare(&format!(
            "SELECT DISTINCT flow_id FROM schedule_fires WHERE flow_id IN ({LIVE_FLOWS}) ORDER BY flow_id"
        ))?;
        stmt.query_map([agent], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?
    };
    for flow in flows {
        if starts_planned(conn, &flow, now_ms)? {
            let reason = if crate::admission::draining(conn)? {
                format!(
                    "flow {flow} has a planned run that waits because Basal is being drained; end the drain, then try again"
                )
            } else {
                format!("flow {flow} has a planned run that is about to start; try again shortly")
            };
            return Ok(Some(Busy {
                code: "run_active",
                reason,
            }));
        }
    }
    Ok(None)
}

/// Whether admission would start a planned run of `flow_id`, now or after a
/// drain. It drops the planned runs of a flow that was removed, has expired, is
/// disabled (which a pause is too) or has no approved version it can use. Such a
/// leftover can still be stored, and it must not hold a move up for good.
fn starts_planned(conn: &Connection, flow_id: &str, now_ms: i64) -> Result<bool> {
    if crate::packages::removed(conn, flow_id)?
        || crate::templates::expired(conn, flow_id, now_ms)?
        || crate::install::is_disabled(conn, flow_id)?
    {
        return Ok(false);
    }
    match crate::install::approved(conn, flow_id) {
        Ok(approved) => Ok(approved.is_some_and(|a| {
            a.code_hash == crate::ids::code_hash(&a.script, &a.manifest)
                && crate::manifest::Manifest::parse_stored(&a.manifest).is_ok()
        })),
        // Admission drops the planned runs of an approval it can't read.
        Err(CoreError::Corrupt(_) | CoreError::Invalid(_)) => Ok(false),
        Err(error) => Err(error),
    }
}

/// An install card still waiting for an answer: its version's approval
/// belongs to this computer's prefrontal and can't follow the move, so the
/// version would be stranded on the receiver.
///
/// The card of a version that itself came with a move holds nothing up. Basal
/// asked for it by itself, so the person may not even know of it, and the next
/// computer asks again. `release` withdraws it.
///
/// Neither does a renewal that hasn't reached Approvals, for example because the
/// vault is locked: there is no card that the person could answer. The end of a
/// hold goes on with it.
fn waiting_card(conn: &Connection, agent: &str) -> Result<Option<Busy>> {
    let card: Option<(String, u32)> = conn
        .query_row(
            &format!(
                "SELECT c.flow_id,c.version FROM install_cards c
                 LEFT JOIN restored_customs w ON w.flow_id=c.flow_id AND w.version=c.version
                                              AND w.install_id=c.install_id
                 WHERE c.state='pending' AND (c.flow_id IN ({LIVE_FLOWS}) OR
                       (w.install_id IS NOT NULL AND EXISTS (SELECT 1 FROM installs i
                            WHERE i.flow_id=w.flow_id AND i.version=w.version AND i.author=?1)))
                   AND CASE WHEN w.install_id IS NOT NULL THEN
                        (c.sending=1 OR c.send_result IS 'unknown' OR c.send_result IS 'filed'
                         OR c.disposition='{keys}')
                   ELSE NOT {} AND NOT EXISTS (SELECT 1 FROM agent_move_pending p
                                        WHERE p.flow_id=c.flow_id AND p.version=c.version) END
                 ORDER BY c.flow_id,c.version LIMIT 1",
                crate::flow_card_renewal::NOT_OUT,
                keys = crate::secret_install_wait::WAITING,
            ),
            [agent],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    Ok(card.map(|(flow, version)| Busy {
        code: "approval_open",
        reason: format!(
            "flow {flow} version {version} waits for an install card's answer on this computer. \
             Answer the card under Approvals, or uninstall the automation, then try again"
        ),
    }))
}

/// One cut's checkpoint on this computer.
#[derive(Debug, Clone, PartialEq)]
pub struct Cut {
    pub cut_id: String,
    pub agent: Option<String>,
    /// `source`, `receiver`, or `unknown` for an abort of a cut never seen.
    pub side: String,
    pub step: String,
    /// The refs (`{ref_kind, ref}` pairs naming the agent being moved)
    /// that the cut's first op named, in that order; later ops on the cut
    /// must name the same set.
    pub refs: Value,
    pub session_ref: Option<String>,
    pub end_offset: Option<u64>,
    pub digest: Option<String>,
    pub fingerprint: Option<String>,
    pub dropped: Option<Value>,
}

pub fn cut(conn: &Connection, cut_id: &str) -> Result<Option<Cut>> {
    conn.query_row(
        "SELECT cut_id,agent_id,side,step,refs,session_ref,end_offset,digest,fingerprint,dropped \
         FROM agent_move_cuts WHERE cut_id=?1",
        [cut_id],
        |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, Option<String>>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, Option<String>>(5)?,
                r.get::<_, Option<i64>>(6)?,
                r.get::<_, Option<String>>(7)?,
                r.get::<_, Option<String>>(8)?,
                r.get::<_, Option<String>>(9)?,
            ))
        },
    )
    .optional()?
    .map(
        |(cut_id, agent, side, step, refs, session_ref, end, digest, fingerprint, dropped)| {
            let json = |text: &str| {
                serde_json::from_str(text)
                    .map_err(|e| CoreError::Corrupt(format!("cut {cut_id}: {e}")))
            };
            Ok(Cut {
                refs: json(&refs)?,
                dropped: dropped.as_deref().map(json).transpose()?,
                end_offset: end
                    .map(|n| {
                        u64::try_from(n)
                            .map_err(|_| CoreError::Corrupt(format!("cut {cut_id} offset")))
                    })
                    .transpose()?,
                cut_id: cut_id.clone(),
                agent,
                side,
                step,
                session_ref,
                digest,
                fingerprint,
            })
        },
    )
    .transpose()
}

/// Writes a cut's checkpoint. [`local`] takes the agent's latest cut by
/// `updated_at`, and the clock can be put back between two cuts, so a cut always
/// gets a later time than every cut of the agent written before it.
pub fn save_cut(tx: &Transaction, cut: &Cut, now_ms: i64) -> Result<()> {
    tx.execute(
        "INSERT INTO agent_move_cuts(cut_id,agent_id,side,step,refs,session_ref,end_offset,digest,fingerprint,dropped,updated_at)
         VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,
            MAX(?11,COALESCE((SELECT MAX(updated_at)+1 FROM agent_move_cuts WHERE agent_id=?2),?11)))
         ON CONFLICT(cut_id) DO UPDATE SET agent_id=excluded.agent_id,side=excluded.side,step=excluded.step,
            refs=excluded.refs,session_ref=excluded.session_ref,end_offset=excluded.end_offset,
            digest=excluded.digest,fingerprint=excluded.fingerprint,dropped=excluded.dropped,updated_at=excluded.updated_at",
        params![
            cut.cut_id,
            cut.agent,
            cut.side,
            cut.step,
            cut.refs.to_string(),
            cut.session_ref,
            cut.end_offset.map(crate::store::sqlite_integer).transpose()?,
            cut.digest,
            cut.fingerprint,
            cut.dropped.as_ref().map(Value::to_string),
            now_ms
        ],
    )?;
    // Archive reopen can activate a cut without writing staged flows.
    if matches!(cut.step.as_str(), "activated" | "aborted") {
        replacement::take_arrival(tx, &cut.cut_id)?;
        if let Some(agent) = &cut.agent {
            residence::changes::owe(agent);
        }
    }
    Ok(())
}

/// The first request and reply recorded for `(cut_id, op)`.
pub fn recorded_reply(conn: &Connection, cut_id: &str, op: &str) -> Result<Option<(Value, Value)>> {
    conn.query_row(
        "SELECT request,reply FROM agent_move_replies WHERE cut_id=?1 AND op=?2",
        params![cut_id, op],
        |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
    )
    .optional()?
    .map(|(request, reply)| {
        let json = |t: &str| serde_json::from_str(t).map_err(|e| CoreError::Corrupt(e.to_string()));
        Ok((json(&request)?, json(&reply)?))
    })
    .transpose()
}

pub fn record_reply(
    tx: &Transaction,
    cut_id: &str,
    op: &str,
    request: &Value,
    reply: &Value,
) -> Result<()> {
    tx.execute(
        "INSERT OR IGNORE INTO agent_move_replies(cut_id,op,request,reply) VALUES (?1,?2,?3,?4)",
        params![cut_id, op, request.to_string(), reply.to_string()],
    )?;
    Ok(())
}

/// A content fingerprint of the agent's live flows: which flows, versions
/// (by code hash), instances, `kv` revisions and runs there are. It leaves
/// out enable state, which the receiver changes on its own as approvals
/// arrive, so it changes only when the flows gain data a cut doesn't hold.
pub fn fingerprint(conn: &Connection, agent: &str) -> Result<String> {
    let list = |sql: &str| -> Result<Vec<String>> {
        let mut stmt = conn.prepare(sql)?;
        let rows = stmt
            .query_map([agent], |r| r.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    };
    let mut content = json!({
        "flows": list(&format!("SELECT flow_id FROM ({LIVE_FLOWS}) ORDER BY flow_id"))?,
        "versions": list(&format!("SELECT flow_id||':'||version||':'||lower(hex(code_hash)) FROM installs WHERE flow_id IN ({LIVE_FLOWS}) ORDER BY flow_id,version"))?,
        "instances": list(&format!("SELECT flow_id||':'||incarnation||':'||params FROM template_instances WHERE flow_id IN ({LIVE_FLOWS}) ORDER BY flow_id"))?,
        "kv": list(&format!("SELECT flow_id||':'||revision||':'||key FROM kv WHERE flow_id IN ({LIVE_FLOWS}) ORDER BY flow_id,key"))?,
        "runs": list(&format!("SELECT run_id FROM run_history WHERE flow_id IN ({LIVE_FLOWS}) ORDER BY run_id"))?,
    });
    let copies = list(&format!(
        "SELECT c.flow_id FROM catalog_copies c WHERE {} ORDER BY c.flow_id",
        live_catalog_copies()
    ))?;
    if !copies.is_empty() {
        content["catalog_copies"] = json!(copies);
    }
    let settings = list(&format!(
        "SELECT f.flow_id||':'||f.params FROM flows f WHERE f.flow_id IN ({LIVE_FLOWS}) AND f.params IS NOT NULL
         UNION ALL SELECT c.flow_id||':'||c.params FROM catalog_copies c WHERE {} AND c.params IS NOT NULL
         ORDER BY 1",
        live_catalog_copies(),
    ))?;
    if !settings.is_empty() {
        content["copy_params"] = json!(settings);
    }
    Ok(stream::hex(&Sha256::digest(stream::canonical(&content))))
}

/// Whether the agent has live flows here at all.
pub fn has_live_flows(conn: &Connection, agent: &str) -> Result<bool> {
    Ok(conn.query_row(
        &format!(
            "SELECT EXISTS({LIVE_FLOWS}) OR EXISTS (
            SELECT 1 FROM catalog_copies c WHERE {})",
            live_catalog_copies()
        ),
        [agent],
        |r| r.get(0),
    )?)
}

/// What this computer holds for the agent, compared with what an incoming
/// cut would bring.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Local {
    /// Nothing the cut lacks: no live flow, or live flows that match the
    /// last cut this computer exported or imported for the agent. A direct
    /// move can also replace a restored copy nobody used.
    AtCut,
    /// Live flows with data no recorded cut holds.
    Advanced,
    /// Live flows that hold nothing anyone could lose, left behind when the
    /// agent moved away without this module taking part in the move: no
    /// cut of the agent was ever recorded here, and none of the flows ran,
    /// stored `kv`, or waits on a card or call outcome. An incoming cut,
    /// with or without an item for this module, replaces the instances and
    /// copies among them, and leaves the agent's own flows that it doesn't
    /// carry ([`own_flows`]). Flows left that way by a cut that carried
    /// nothing are unused again for the next cut until they change.
    Unused,
}

/// What the receiver knows about the arriving cut.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArrivalKind {
    /// A confirmed direct move, not an archive file or carried import.
    DirectMove,
    /// An archive file, a carried import, or an unclassified arrival.
    Ordinary,
}

/// Whether even an empty direct move can replace the whole restored copy.
/// Local history is not evidence of use when it came from the backup.
pub fn can_replace_restored(conn: &Connection, agent: &str, kind: ArrivalKind) -> Result<bool> {
    let restored = restored_use::read(conn, agent)?;
    Ok(kind == ArrivalKind::DirectMove
        && restored == Some(RestoreUse::Unused)
        && move_hold(conn, agent)?.is_none())
}

/// The flow ids a cut of the agent (`?1`) would carry: live flows and live
/// catalog copies, including copies not yet materialized as a flow.
fn live_flow_ids() -> String {
    format!(
        "{LIVE_FLOWS} UNION SELECT c.flow_id FROM catalog_copies c WHERE {}",
        live_catalog_copies()
    )
}

/// Whether this computer ever recorded the agent's flows leaving or arriving
/// in a cut: any cut of the agent except one still only imported (nothing
/// written yet) or aborted (nothing moved). A move refused here and aborted
/// must not make its own retry look like the agent once left from here.
fn has_cut_history(conn: &Connection, agent: &str) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM agent_move_cuts WHERE agent_id=?1 AND step NOT IN ('imported','aborted'))",
        [agent],
        |r| r.get(0),
    )?)
}

/// What a live flow of the agent holds that a move could lose, checked in
/// this order: `local_runs` (a finished or live run), `local_data` (`kv`)
/// or `open_card` (an unsettled call outcome, an open decision card or an
/// install card that the person may have). `None` when no flow holds any of them.
fn first_use(conn: &Connection, agent: &str) -> Result<Option<(&'static str, String)>> {
    let ids = live_flow_ids();
    for (code, sql) in [
        (
            "local_runs",
            format!(
                "SELECT flow_id FROM (SELECT flow_id FROM run_history UNION SELECT flow_id FROM live_runs)
                 WHERE flow_id IN ({ids}) ORDER BY flow_id LIMIT 1"
            ),
        ),
        (
            "local_data",
            format!("SELECT flow_id FROM kv WHERE flow_id IN ({ids}) ORDER BY flow_id LIMIT 1"),
        ),
        (
            "open_card",
            format!(
                "SELECT flow_id FROM (
                    SELECT r.flow_id FROM obligations o JOIN run_history r USING(run_id) WHERE o.state<>'settled'
                    UNION SELECT flow_id FROM decision_cards WHERE state='open'
                    UNION SELECT flow_id FROM install_cards c WHERE state='pending' AND NOT {})
                 WHERE flow_id IN ({ids}) ORDER BY flow_id LIMIT 1",
                crate::flow_card_renewal::NOT_OUT
            ),
        ),
    ] {
        let flow: Option<String> = conn.query_row(&sql, [agent], |r| r.get(0)).optional()?;
        if let Some(flow) = flow {
            return Ok(Some((code, flow)));
        }
    }
    Ok(None)
}

pub fn local(conn: &Connection, agent: &str) -> Result<Local> {
    local_for_arrival(conn, agent, ArrivalKind::Ordinary)
}

pub fn local_for_arrival(conn: &Connection, agent: &str, kind: ArrivalKind) -> Result<Local> {
    match restored_use::read(conn, agent)? {
        Some(RestoreUse::Used) => Ok(Local::Advanced),
        Some(RestoreUse::Unused)
            if kind == ArrivalKind::DirectMove && move_hold(conn, agent)?.is_none() =>
        {
            Ok(Local::AtCut)
        }
        _ => local_history(conn, agent),
    }
}

fn local_history(conn: &Connection, agent: &str) -> Result<Local> {
    if !has_live_flows(conn, agent)? {
        return Ok(Local::AtCut);
    }
    if !has_cut_history(conn, agent)? && first_use(conn, agent)?.is_none() {
        return Ok(Local::Unused);
    }
    // An archived agent's rows are compared with the cut its hold names,
    // whatever the clock said when other cuts were written.
    let archived = match hold(conn, agent)? {
        Some(Hold::Archived { cut_id, .. }) => Some(cut_id),
        _ => None,
    };
    let last: Option<(String, bool)> = conn
        .query_row(
            "SELECT fingerprint, step='activated' AND session_ref IS NULL FROM agent_move_cuts \
             WHERE agent_id=?1 AND fingerprint IS NOT NULL \
             AND step IN ('exported','released','activated') AND (?2 IS NULL OR cut_id=?2) \
             ORDER BY updated_at DESC, cut_id DESC LIMIT 1",
            params![agent, archived],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let Some((last, brought_nothing)) = last else {
        return Ok(Local::Advanced);
    };
    Ok(if last != fingerprint(conn, agent)? {
        Local::Advanced
    } else if brought_nothing {
        // All that is live was left here by that cut, and hasn't been used
        // since: a run or a stored value would show in the fingerprint.
        Local::Unused
    } else {
        Local::AtCut
    })
}

/// Why [`local`] answered [`Local::Advanced`], in words the operator can
/// act on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Advance {
    /// `local_runs`, `local_data` or `open_card` (see [`first_use`]) when no
    /// earlier cut of the agent was recorded here; `local_changes_since_cut`
    /// when one was and the flows changed since, or for use after a restore.
    pub code: &'static str,
    /// The flow it names: its display name, when one can be worded, and its
    /// id. `None` for `local_changes_since_cut`, which no single flow explains.
    pub flow: Option<(Option<String>, String)>,
    used_since_restore: bool,
}

impl Advance {
    /// Whether this conflict identifies an automation stopped by a replacement on
    /// this computer. An explanation without a named flow needs the stop on
    /// every live copy, including requested Catalog copies that have no flow row yet.
    pub fn replacement_conflict(&self, conn: &Connection, agent: &str) -> Result<bool> {
        // A later pause does not explain why the restored copy cannot be replaced.
        if self.used_since_restore {
            return Ok(false);
        }
        let stopped = |id: &str| {
            crate::replacement_stop::read(conn, id).map(|stop| stop.is_some_and(|s| s.replacement))
        };
        if let Some((_, id)) = &self.flow {
            return stopped(id);
        }
        let mut stmt = conn.prepare(&live_flow_ids())?;
        let mut ids = stmt.query([agent])?;
        let mut any = false;
        while let Some(row) = ids.next()? {
            let id: String = row.get(0)?;
            if !stopped(&id)? {
                return Ok(false);
            }
            any = true;
        }
        Ok(any)
    }

    /// One plain sentence. Fixed reasons stay intact. A flow-specific reason
    /// is capped at `max` bytes, dropping its display name if needed.
    pub fn sentence(&self, max: usize) -> String {
        if self.used_since_restore {
            return "This Fonso's automations were used on the destination computer after the backup was restored.".into();
        }
        let Some((name, flow)) = &self.flow else {
            return "The destination has changes to this Fonso's automations that the move could overwrite.".into();
        };
        let what = match self.code {
            "local_runs" => "ran on the destination computer.",
            "local_data" => "saved data on the destination computer.",
            _ => "has an open question or an unconfirmed result on the destination computer.",
        };
        if let Some(name) = name {
            let named = format!("{name} ({flow}) {what}");
            if named.len() <= max {
                return named;
            }
        }
        let mut plain = format!("{flow} {what}");
        if plain.len() > max {
            let mut end = max;
            while !plain.is_char_boundary(end) {
                end -= 1;
            }
            plain.truncate(end);
        }
        plain
    }
}

/// Explains a [`Local::Advanced`] answer of [`local`].
pub fn advance(conn: &Connection, agent: &str) -> Result<Advance> {
    if restored_use::read(conn, agent)? == Some(RestoreUse::Used) {
        return Ok(Advance {
            code: "local_changes_since_cut",
            flow: None,
            used_since_restore: true,
        });
    }
    if !has_cut_history(conn, agent)?
        && let Some((code, flow)) = first_use(conn, agent)?
    {
        return Ok(Advance {
            code,
            flow: Some((crate::display::stored_name(conn, &flow, None)?, flow)),
            used_since_restore: false,
        });
    }
    Ok(Advance {
        code: "local_changes_since_cut",
        flow: None,
        used_since_restore: false,
    })
}

/// A flow the stream carries that belongs to someone else here.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Collision {
    pub flow_id: String,
    /// The other owner, or `None` when no owner or author is recorded.
    pub owner: Option<String>,
}

pub fn collision(conn: &Connection, agent: &str, staged: &Staged) -> Result<Option<Collision>> {
    for flow_id in staged.flow_ids() {
        let exists: bool = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM flows WHERE flow_id=?1)",
            [&flow_id],
            |r| r.get(0),
        )?;
        if !exists {
            continue;
        }
        let owner: Option<String> = conn
            .query_row(
                "SELECT agent_id FROM agent_move_flow_agents WHERE flow_id=?1",
                [&flow_id],
                |r| r.get(0),
            )
            .optional()?;
        if owner.as_deref() != Some(agent) {
            return Ok(Some(Collision { flow_id, owner }));
        }
    }
    Ok(None)
}

/// Freezes the agent for `cut_id`, rechecking in the same transaction that
/// none of its flows is busy or has a planned run ([`cut_busy`]). An agent
/// already tombstoned or archived here keeps that hold (its flows are stopped
/// already).
pub fn freeze(
    tx: &Transaction,
    agent: &str,
    cut_id: &str,
    now_ms: i64,
) -> Result<std::result::Result<(), Busy>> {
    if let Some(busy) = cut_busy(tx, agent, now_ms)? {
        return Ok(Err(busy));
    }
    let prior = hold(tx, agent)?;
    let residence_held = prior.as_ref().is_some_and(residence::is_hold);
    match &prior {
        _ if residence_held => {
            if let Some(other) = residence::latest_source_in_progress(tx, agent)?
                && other != cut_id
            {
                return Ok(Err(Busy {
                    code: "move_in_progress",
                    reason: format!("another move of this agent (cut {other}) has not finished"),
                }));
            }
        }
        Some(Hold::Moved { .. } | Hold::Archived { .. }) => {}
        Some(Hold::Frozen { cut_id: other }) if other != cut_id => {
            return Ok(Err(Busy {
                code: "move_in_progress",
                reason: format!("another move of this agent (cut {other}) has not finished"),
            }));
        }
        _ => {}
    }
    if residence_held || !matches!(prior, Some(Hold::Moved { .. } | Hold::Archived { .. })) {
        // A Resume approval that could be visible in Approvals already
        // blocked the freeze. Cancel unsent attempts and invalidate work
        // that has not reserved an attempt yet.
        let waiting = tx
            .prepare(&format!(
                "SELECT w.flow_id FROM restored_customs w JOIN installs i USING(flow_id,version)
                     WHERE w.flow_id IN ({LIVE_FLOWS}) OR i.author=?1"
            ))?
            .query_map([agent], |r| r.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        for flow in waiting {
            customs::displace_attempt(tx, &flow, now_ms)?;
        }
        if !residence_held {
            tx.execute(
                "INSERT INTO agent_move_holds(agent_id,kind,cut_id,holder,at) VALUES (?1,'frozen',?2,NULL,?3)
                 ON CONFLICT(agent_id) DO UPDATE SET kind='frozen',cut_id=excluded.cut_id,holder=NULL,at=excluded.at",
                params![agent, cut_id, now_ms],
            )?;
        }
    }
    Ok(Ok(()))
}

/// Lifts the freeze `cut_id` set. A freeze of another cut, or a tombstone,
/// stays.
pub fn lift(tx: &Transaction, agent: &str, cut_id: &str, now: i64) -> Result<()> {
    lift_with_schedule(tx, agent, cut_id, now, &SchedulerConfig::default())
}

/// Like [`lift`], using the runtime's schedule settings. The filer needs a wake
/// after commit.
pub fn lift_with_schedule(
    tx: &Transaction,
    agent: &str,
    cut_id: &str,
    now: i64,
    schedule: &SchedulerConfig,
) -> Result<()> {
    lift_freeze(tx, agent, cut_id, now, schedule)?;
    Ok(())
}

/// An abort only affects the residence epoch if it actually lifts this freeze.
pub fn abort_freeze(
    tx: &Transaction,
    agent: &str,
    cut_id: &str,
    now: i64,
    schedule: &SchedulerConfig,
) -> Result<()> {
    if lift_freeze(tx, agent, cut_id, now, schedule)? {
        crate::residence_epoch::mark_move_returned(tx, agent)?;
    }
    Ok(())
}

fn lift_freeze(
    tx: &Transaction,
    agent: &str,
    cut_id: &str,
    now: i64,
    schedule: &SchedulerConfig,
) -> Result<bool> {
    let lifted = tx.execute(
        "DELETE FROM agent_move_holds WHERE agent_id=?1 AND kind='frozen' AND cut_id=?2",
        params![agent, cut_id],
    )?;
    if lifted != 0 {
        catch_up_hold_ended(tx, agent, now, schedule)?;
    }
    Ok(lifted != 0)
}

fn catch_up_hold_ended(
    tx: &Transaction,
    agent: &str,
    now: i64,
    schedule: &SchedulerConfig,
) -> Result<()> {
    catalog_copies::settle_local_hold(tx, agent, now, schedule)?;
    crate::templates::raise_early_ends(tx, now)?;
    Ok(())
}

/// Encodes the agent's live flows as a `basal-flows/2` stream for
/// `cut_id`. `Err(Ok(message))` means the agent's flows can't be carried
/// (too large); `Err(Err(error))` is a store failure.
pub fn encode(
    conn: &Connection,
    agent: &str,
    cut_id: &str,
) -> Result<std::result::Result<Vec<u8>, String>> {
    use stream::{CALL, CATALOG_COPY, FLOW, GENERATION, HISTORY, KV, SNAPSHOT, rows};
    let mut writer = stream::Writer::new();
    let mut counts = BTreeMap::from(
        [
            "flow",
            "instance",
            "generation",
            "kv",
            "snapshot",
            "history",
        ]
        .map(|k| (k.to_owned(), 0)),
    );
    let flows = rows(
        conn,
        FLOW,
        "f.",
        &format!("FROM flows f WHERE f.flow_id IN ({LIVE_FLOWS}) ORDER BY f.flow_id"),
        &[&agent],
    )?;
    let copies = rows(
        conn,
        CATALOG_COPY,
        "",
        &format!(
            "FROM catalog_copies c LEFT JOIN catalog_ensure_generations g USING(package,agent_id)
            WHERE {} ORDER BY c.flow_id",
            live_catalog_copies()
        ),
        &[&agent],
    )?;
    let mut copies: BTreeMap<_, _> = copies
        .into_iter()
        .map(|copy| {
            (
                copy["flow_id"].as_str().unwrap_or_default().to_owned(),
                copy,
            )
        })
        .collect();
    let mut snapshots = BTreeSet::new();
    let mut withdrawn = Vec::new();
    let mut history = Vec::new();
    for flow in flows {
        let id = flow["flow_id"].as_str().unwrap_or_default().to_owned();
        let wrote = if let Some(copy) = copies.remove(&id) {
            write_catalog_frame(
                &mut writer,
                copy,
                replacement::catalog_flow(conn, &id, Some(&flow))?,
            )
        } else {
            withdrawn.extend(withdrawn_version(conn, &id)?);
            write_flow_frames(conn, &mut writer, &id, flow)?
        };
        if let Err(message) = wrote {
            return Ok(Err(message));
        }
        for mut entry in rows(
            conn,
            KV,
            "",
            "FROM kv WHERE flow_id=?1 ORDER BY key",
            &[&id],
        )? {
            entry.insert("kind".into(), json!("kv"));
            if let Err(message) = writer.frame(&Value::Object(entry)) {
                return Ok(Err(message));
            }
        }
        let mut stmt = conn.prepare(
            "SELECT h.run_id, s.flow_version, lower(hex(s.code_hash)) FROM run_history h JOIN run_snapshots s USING(snapshot_id) \
             WHERE h.flow_id=?1 ORDER BY h.admit_seq, h.run_id",
        )?;
        let runs = stmt
            .query_map([&id], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, String>(2)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        for (run_id, version, hash) in runs {
            snapshots.insert((id.clone(), version, hash.clone()));
            history.push((run_id, hash));
        }
    }
    for (id, copy) in copies {
        let flow = replacement::catalog_flow(conn, &id, None)?;
        if let Err(message) = write_catalog_frame(&mut writer, copy, flow) {
            return Ok(Err(message));
        }
    }
    for mut generation in rows(
        conn,
        GENERATION,
        "",
        "FROM instance_generations g WHERE agent_id=?1
         AND NOT EXISTS (SELECT 1 FROM catalog_installs i WHERE i.package=g.package)
         AND NOT EXISTS (SELECT 1 FROM catalog_copies c WHERE c.package=g.package AND c.agent_id=?1)
         AND NOT EXISTS (SELECT 1 FROM catalog_ensure_generations e WHERE e.package=g.package AND e.agent_id=?1)
         ORDER BY package",
        &[&agent],
    )? {
        generation.insert("kind".into(), json!("generation"));
        if let Err(message) = writer.frame(&Value::Object(generation)) {
            return Ok(Err(message));
        }
    }
    // Each of these comes after every other snapshot of its flow, which is how
    // the receiver knows it: see `Staged::materialized_version`.
    for snapshot in &withdrawn {
        snapshots.retain(|(flow_id, version, hash): &(String, i64, String)| {
            snapshot["flow_id"] != flow_id.as_str()
                || snapshot["flow_version"] != *version
                || snapshot["code_hash"] != hash.as_str()
        });
    }
    for (flow_id, version, hash) in snapshots {
        let found = rows(
            conn,
            SNAPSHOT,
            "",
            "FROM run_snapshots WHERE flow_id=?1 AND flow_version=?2 AND lower(hex(code_hash))=?3 LIMIT 1",
            &[&flow_id, &version, &hash],
        )?;
        for mut snapshot in found {
            snapshot.insert("kind".into(), json!("snapshot"));
            if let Err(message) = writer.frame(&Value::Object(snapshot)) {
                return Ok(Err(message));
            }
        }
    }
    for snapshot in withdrawn {
        if let Err(message) = writer.frame(&Value::Object(snapshot)) {
            return Ok(Err(message));
        }
    }
    for (run_id, hash) in history {
        for mut run in rows(
            conn,
            HISTORY,
            "",
            "FROM run_history WHERE run_id=?1",
            &[&run_id],
        )? {
            let calls = rows(
                conn,
                CALL,
                "",
                "FROM run_calls WHERE run_id=?1 ORDER BY position",
                &[&run_id],
            )?;
            run.insert("kind".into(), json!("history"));
            run.insert("code_hash".into(), json!(hash));
            run.insert(
                "calls".into(),
                Value::Array(calls.into_iter().map(Value::Object).collect()),
            );
            if let Err(message) = writer.frame(&Value::Object(run)) {
                return Ok(Err(message));
            }
        }
    }
    counts.insert("queued_event".into(), queued_events(conn, agent)?);
    Ok(writer.finish(agent, cut_id, counts))
}

/// The version of the instance `flow_id` as a run snapshot, when its approval
/// was withdrawn: the flow's record then names no version. `None` as well when
/// this computer no longer has that version's code.
///
/// Readers have always accepted a snapshot that no run names, while a new
/// member on the instance's record would make an older one refuse the stream.
fn withdrawn_version(conn: &Connection, flow_id: &str) -> Result<Option<Map<String, Value>>> {
    Ok(standing::withdrawn_code(conn, flow_id)?.map(|code| {
        // The approval may be gone because the stored hash didn't match this
        // script and manifest. Readers check that it does, so take it from them.
        let hash = stream::hex(&crate::ids::code_hash(&code.script, &code.manifest));
        Map::from_iter([
            ("kind".to_owned(), json!("snapshot")),
            ("flow_id".to_owned(), json!(flow_id)),
            ("flow_version".to_owned(), json!(code.version)),
            ("code_hash".to_owned(), json!(hash)),
            ("script".to_owned(), json!(code.script)),
            ("manifest".to_owned(), json!(code.manifest)),
        ])
    }))
}

fn write_catalog_frame(
    writer: &mut stream::Writer,
    mut copy: Map<String, Value>,
    flow: Value,
) -> std::result::Result<(), String> {
    if copy.get("params").is_some_and(Value::is_null) {
        copy.remove("params");
    }
    copy.insert("kind".into(), json!("catalog_copy"));
    copy.insert("flow".into(), flow);
    writer.frame(&Value::Object(copy))
}

fn write_flow_frames(
    conn: &Connection,
    writer: &mut stream::Writer,
    id: &str,
    mut flow: Map<String, Value>,
) -> Result<std::result::Result<(), String>> {
    use stream::{INSTANCE, POLICY, SCHEDULE, VERSION, rows};
    let versions = rows(
        conn,
        VERSION,
        "",
        "FROM installs WHERE flow_id=?1 ORDER BY version",
        &[&id],
    )?;
    let policies = rows(
        conn,
        POLICY,
        "",
        "FROM install_tool_policies WHERE flow_id=?1 ORDER BY version,module,op",
        &[&id],
    )?;
    let schedule = rows(
        conn,
        SCHEDULE,
        "",
        "FROM schedules WHERE flow_id=?1",
        &[&id],
    )?;
    let package_hash = standing::stored_package_hash(conn, id)?;
    flow.insert("kind".into(), json!("flow"));
    if flow.get("params").is_some_and(Value::is_null) {
        flow.remove("params");
    }
    let mut versions = versions;
    let mut schedule = schedule;
    let stop = crate::replacement_stop::read(conn, id)?;
    let person = stop.and_then(|_| replacement::person_stop(&flow));
    // A flow that moved in and still waits for approval here leaves in
    // the state it arrived with, so the next computer waits for the
    // same approval instead of finding it stopped by this move.
    let waiting: Option<(i64, String, Vec<u8>)> = conn
        .query_row(
            "SELECT version,restore,code_hash FROM agent_move_pending WHERE flow_id=?1",
            [id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    let restored_pin = conn
        .query_row(
            "SELECT w.version FROM restored_customs w JOIN installs i USING(flow_id,version)
             JOIN flows f USING(flow_id)
             WHERE w.flow_id=?1 AND f.removed=0 AND i.revoked_at IS NULL
               AND NOT EXISTS (SELECT 1 FROM revoked_install_ids r WHERE r.install_id=i.install_id)",
            [id],
            |r| r.get::<_, i64>(0),
        )
        .optional()?;
    if let Some(version) = restored_pin {
        // Carry the saved version as a paused source flow. The receiver
        // discards the approval fields and asks for its own approval.
        flow.insert("approved_version".into(), json!(version));
        if stop.is_none()
            && flow["disabled_by"]
                .as_str()
                .is_some_and(crate::install::basal_disable)
            && flow["disabled_reason"] == "grant_lost"
        {
            // A new approval can lift a grant-loss pause, but must not lift
            // the pause of a restored automation carried to another store.
            flow.insert("disabled_by".into(), json!(RESTORE_HOLD));
            flow.insert("disabled_reason".into(), json!("restored"));
        }
        for v in &mut versions {
            if v["version"].as_i64() == Some(version) && v["state"] == "validated" {
                v.insert("state".into(), json!("approved"));
                v.insert("approval_ref".into(), json!("basal:moved"));
                for field in ["approved_at", "approval_kind", "approval_rule"] {
                    v.insert(field.into(), Value::Null);
                }
            }
        }
    } else if let Some((version, restore, _)) = &waiting {
        let version = *version;
        let restore = replacement::decode_restore(id, restore)?;
        for key in ["state", "disabled_by", "disabled_reason", "disabled_at"] {
            flow.insert(key.into(), restore.get(key).cloned().unwrap_or(Value::Null));
        }
        flow.insert("approved_version".into(), json!(version));
        for v in versions
            .iter_mut()
            .filter(|v| v["version"].as_i64() == Some(version))
        {
            if v["state"] == "validated" {
                v.insert("state".into(), json!("approved"));
                v.insert("approval_ref".into(), json!("basal:moved"));
            }
        }
        if restore.get("state").and_then(Value::as_str) == Some("enabled") {
            for s in schedule.iter_mut() {
                s.insert("state".into(), json!("active"));
            }
        }
    }
    if let Some(stop) = stop {
        // A person's stop on the live copy takes precedence over a person's
        // stop saved while waiting for move approval.
        let fields = person.or_else(|| replacement::person_stop(&flow));
        flow.extend(replacement::exported_disable(stop, fields));
        flow.insert("state".into(), json!("disabled"));
        for s in &mut schedule {
            s.insert("state".into(), json!("disabled"));
        }
    }
    flow.insert(
        "versions".into(),
        Value::Array(versions.into_iter().map(Value::Object).collect()),
    );
    flow.insert(
        "policies".into(),
        Value::Array(policies.into_iter().map(Value::Object).collect()),
    );
    flow.insert(
        "schedule".into(),
        schedule
            .into_iter()
            .next()
            .map_or(Value::Null, Value::Object),
    );
    let package_hash = match (&waiting, flow["package"].is_string()) {
        // The code the instance waits to see approved, whether or not
        // this computer has its template yet.
        (Some((_, _, waited)), true) => {
            Some(waited.clone()).filter(|hash| hash.as_slice() != UNKNOWN_HASH.as_slice())
        }
        _ => package_hash,
    };
    flow.insert(
        "package_code_hash".into(),
        package_hash.map_or(Value::Null, |h| json!(stream::hex(&h))),
    );
    if let Err(message) = writer.frame(&Value::Object(flow)) {
        return Ok(Err(message));
    }
    for mut instance in rows(
        conn,
        INSTANCE,
        "",
        "FROM template_instances WHERE flow_id=?1",
        &[&id],
    )? {
        instance.insert("kind".into(), json!("instance"));
        if crate::templates::creation_missing(conn, id)? {
            let source = crate::templates::creation_source_incarnation(conn, id)?;
            instance.insert("creation_missing".into(), json!(source));
        }
        if let Err(message) = writer.frame(&Value::Object(instance)) {
            return Ok(Err(message));
        }
    }
    Ok(Ok(()))
}

/// Events waiting in the backlog of the agent's live flows.
pub fn queued_events(conn: &Connection, agent: &str) -> Result<u64> {
    Ok(conn.query_row(
        &format!(
            "SELECT COUNT(*) FROM event_receipts WHERE state='backlog' AND flow_id IN ({LIVE_FLOWS})"
        ),
        [agent],
        |r| crate::store::read_unsigned(r, 0),
    )?)
}

/// The agent a flow belongs to: its owner, or before any approval the single
/// author of its versions. The same rule decides which flows a move carries.
pub fn flow_agent(conn: &Connection, flow_id: &str) -> Result<Option<String>> {
    Ok(conn
        .query_row(
            "SELECT agent_id FROM agent_move_flow_agents WHERE flow_id=?1",
            [flow_id],
            |r| r.get(0),
        )
        .optional()?)
}

/// Whether `flow_id` is a tombstone: its agent moved to another computer.
pub fn tombstoned(conn: &Connection, flow_id: &str) -> Result<bool> {
    Ok(conn
        .query_row(
            "SELECT COALESCE(removed_by,'') LIKE 'moved:%' AND removed_by<>?2 FROM flows WHERE flow_id=?1",
            params![flow_id, REPLACED],
            |r| r.get(0),
        )
        .optional()?
        .unwrap_or(false))
}

/// What `release` did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Released {
    /// The flows tombstoned, whose routes the caller releases.
    pub flows: Vec<String>,
    /// Backlogged events discarded: they wait on this computer's event
    /// providers, so they can't follow the move. This counts every one,
    /// including those queued after the cut, which the receiver's
    /// `dropped` count could not include.
    pub queued_events: u64,
}

/// Turns the agent's freeze into a tombstone naming `holder`: its flows are
/// marked moved and stopped, their planned fires and queued events are
/// discarded, and pending install cards for them are settled as superseded.
pub fn release(
    tx: &Transaction,
    agent: &str,
    cut_id: &str,
    holder: &str,
    now_ms: i64,
) -> Result<Released> {
    residence::changes::before(tx, agent, now_ms)?;
    let prior = move_hold(tx, agent)?;
    let already_moved = matches!(prior, Some(Hold::Moved { .. }));
    residence::receipt::release(tx, agent, cut_id, prior.as_ref(), holder, now_ms)?;
    let queued_events = queued_events(tx, agent)?;
    let flows: Vec<String> = {
        let mut stmt = tx.prepare(&format!("{LIVE_FLOWS} ORDER BY flow_id"))?;
        stmt.query_map([agent], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?
    };
    let at =
        jiff::Timestamp::from_millisecond(now_ms).map_err(|e| CoreError::Invalid(e.to_string()))?;
    for flow in &flows {
        customs::displace_attempt(tx, flow, now_ms)?;
        tx.execute("DELETE FROM restored_customs WHERE flow_id=?1", [flow])?;
        let pending: Vec<u32> = {
            let mut stmt = tx.prepare(
                "SELECT version FROM install_cards WHERE flow_id=?1 AND state='pending'",
            )?;
            stmt.query_map([flow], |r| r.get(0))?
                .collect::<rusqlite::Result<_>>()?
        };
        for version in pending {
            crate::install::supersede_pending_card(tx, flow, version, now_ms)?;
        }
        tx.execute(
            &format!(
                "UPDATE flows SET state='disabled', \
                 disabled_by=CASE WHEN {STOPPED_BY_PERSON} THEN disabled_by ELSE ?2 END, \
                 disabled_reason=CASE WHEN {STOPPED_BY_PERSON} THEN disabled_reason ELSE 'moved' END, \
                 disabled_at=CASE WHEN {STOPPED_BY_PERSON} THEN disabled_at ELSE ?3 END, \
                 removed=1, removed_by=?4, removed_at=?3 WHERE flow_id=?1"
            ),
            params![flow, MOVE_ACTOR, now_ms, format!("{MOVED_PREFIX}{holder}")],
        )?;
        crate::schedule::table::disable(tx, flow, at)?;
        tx.execute(
            "UPDATE event_receipts SET state='refused' WHERE flow_id=?1 AND state='backlog'",
            [flow],
        )?;
        tx.execute("DELETE FROM agent_move_pending WHERE flow_id=?1", [flow])?;
    }
    crate::owner_cards::drop_unsent(tx, agent, now_ms)?;
    tx.execute(
        "INSERT INTO agent_move_holds(agent_id,kind,cut_id,holder,at) VALUES (?1,'moved',?2,?3,?4)
         ON CONFLICT(agent_id) DO UPDATE SET kind='moved',cut_id=excluded.cut_id,holder=excluded.holder,at=excluded.at",
        params![agent, cut_id, holder, now_ms],
    )?;
    catalog_copies::finish_deferred_detaches(tx, agent, now_ms)?;
    if !already_moved {
        catalog_copies::release_agent_copies(tx, agent, now_ms)?;
    }
    restored_use::clear_in_tx(tx, agent)?;
    home_wait::clear_in_tx(tx, agent)?;
    Ok(Released {
        flows,
        queued_events,
    })
}

/// Turns the agent's freeze into an archive hold naming the archive file
/// `archive`. Unlike [`release`], the flow rows are left exactly as they are
/// (enable state, approvals, schedules, instances, `kv` and history): the
/// hold keeps them frozen, and a restore on this computer reopens them as
/// they were ([`reopen`]). Backlogged events are discarded as on a move:
/// they wait on this computer's event providers, and a restore elsewhere
/// can't carry them. The open card of a flow that came with a move is
/// withdrawn, because answering it would do nothing now. The flow still waits,
/// so Basal asks again after a reopen. A restored automation keeps its wait
/// too, but only the operator can ask for its approval after a reopen.
pub fn archive(
    tx: &Transaction,
    agent: &str,
    cut_id: &str,
    archive: &str,
    now_ms: i64,
) -> Result<Released> {
    residence::changes::before(tx, agent, now_ms)?;
    residence::receipt::archive(tx, agent, cut_id, move_hold(tx, agent)?.as_ref())?;
    let queued_events = queued_events(tx, agent)?;
    let flows: Vec<String> = {
        let mut stmt = tx.prepare(&format!("{LIVE_FLOWS} ORDER BY flow_id"))?;
        stmt.query_map([agent], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?
    };
    for flow in &flows {
        customs::displace_attempt(tx, flow, now_ms)?;
        tx.execute(
            "UPDATE event_receipts SET state='refused' WHERE flow_id=?1 AND state='backlog'",
            [flow],
        )?;
    }
    let cards: Vec<String> = {
        let mut stmt = tx.prepare(
            "SELECT c.card_id FROM agent_move_pending p
             JOIN install_cards c ON c.flow_id=p.flow_id AND c.version=p.version
             WHERE p.agent_id=?1 AND c.state='pending' ORDER BY c.card_id",
        )?;
        stmt.query_map([agent], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?
    };
    for id in cards {
        if let Some(card) = crate::cards::load(tx, &id)? {
            crate::cards::finish_attempt(
                tx,
                basal_host::consent::InstallKind::Flow,
                &card,
                "withdrawn",
                None,
                now_ms,
            )?;
        }
    }
    tx.execute(
        "INSERT INTO agent_move_holds(agent_id,kind,cut_id,holder,at) VALUES (?1,'archived',?2,?3,?4)
         ON CONFLICT(agent_id) DO UPDATE SET kind='archived',cut_id=excluded.cut_id,holder=excluded.holder,at=excluded.at",
        params![agent, cut_id, archive, now_ms],
    )?;
    restored_use::clear_in_tx(tx, agent)?;
    home_wait::clear_in_tx(tx, agent)?;
    Ok(Released {
        flows,
        queued_events,
    })
}

/// Lifts the archive hold that the cut `archive_cut` left on the agent.
/// Retained flows resume unless the catalog detached them during the hold.
/// Returns whether such a hold was there; any other hold stays.
pub fn reopen(tx: &Transaction, agent: &str, archive_cut: &str, now: i64) -> Result<bool> {
    reopen_with_schedule(tx, agent, archive_cut, now, &SchedulerConfig::default())
}

/// Like [`reopen`], using the runtime's schedule settings. The filer needs a
/// wake after commit.
pub fn reopen_with_schedule(
    tx: &Transaction,
    agent: &str,
    archive_cut: &str,
    now: i64,
    schedule: &SchedulerConfig,
) -> Result<bool> {
    let reopened = tx.execute(
        "DELETE FROM agent_move_holds WHERE agent_id=?1 AND kind='archived' AND cut_id=?2",
        params![agent, archive_cut],
    )? > 0;
    if reopened {
        home_wait::clear_in_tx(tx, agent)?;
        residence::receipt::clear(tx, agent)?;
        catch_up_hold_ended(tx, agent, now, schedule)?;
        restored_use::clear_in_tx(tx, agent)?;
    }
    Ok(reopened)
}

/// Why `activate` wrote nothing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ActivateRefusal {
    /// The receiver's flows are in use and cannot be replaced yet.
    Busy(Busy),
    /// This computer's live copy of the agent's flows gained data the cut
    /// lacks since `diverged`.
    Advanced,
    /// A flow the cut carries belongs to someone else here.
    Collision(Collision),
    /// The stream holds something this store refuses (a constraint the
    /// rows break): a fault in the moved data, not a transient one.
    Rejected(String),
}

fn sql_error(error: rusqlite::Error) -> ActivateRefusal {
    ActivateRefusal::Rejected(error.to_string())
}

/// Deletes the rows of the agent's old copy of `flow_id` that the incoming
/// copy replaces. The `flows` row itself is updated in place by the caller,
/// so rows keyed to it elsewhere (event receipts, health counters) stay.
fn clear_old_copy(tx: &Transaction, flow_id: &str, now_ms: i64) -> Result<()> {
    const SETTLED: &str = "FROM run_history WHERE flow_id=?1 AND NOT EXISTS
        (SELECT 1 FROM obligations o WHERE o.run_id=run_history.run_id AND o.state<>'settled')";
    // The run log keeps a file until each run in it has provably ended, and
    // once a run's history is gone, only a tombstone proves it. Earlier builds
    // ended a retried run that made no write without leaving a tombstone.
    let ended: Vec<(String, String)> = {
        let mut stmt = tx.prepare(&format!(
            "SELECT run_id,trigger_id {SETTLED} ORDER BY admit_seq,run_id"
        ))?;
        stmt.query_map([flow_id], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<rusqlite::Result<_>>()?
    };
    for (run_id, trigger_id) in &ended {
        crate::run_retention::tombstone_trigger(tx, flow_id, trigger_id, run_id, now_ms)?;
    }
    tx.execute(&format!("DELETE {SETTLED}"), [flow_id])?;
    tx.execute(
        "DELETE FROM run_snapshots WHERE flow_id=?1 AND snapshot_id NOT IN (SELECT snapshot_id FROM run_history UNION SELECT snapshot_id FROM live_runs)",
        [flow_id],
    )?;
    tx.execute("DELETE FROM kv WHERE flow_id=?1", [flow_id])?;
    crate::schedule::table::remove(tx, flow_id)?;
    tx.execute(
        "DELETE FROM template_event_outbox WHERE flow_id=?1",
        [flow_id],
    )?;
    tx.execute("DELETE FROM template_instances WHERE flow_id=?1", [flow_id])?;
    // The incoming instance supplies its own evidence that its creation run is missing.
    tx.execute(
        "DELETE FROM meta WHERE key IN (?1,?2)",
        params![
            crate::templates::missing_creation_key(flow_id),
            crate::templates::creation_source_key(flow_id),
        ],
    )?;
    tx.execute(
        "DELETE FROM instance_revocations WHERE flow_id=?1",
        [flow_id],
    )?;
    // Queue cleanup while the old card and its local install identity still
    // exist. Deleting the installs below then removes the wait by cascade.
    customs::displace_attempt(tx, flow_id, now_ms)?;
    crate::restore_at_rest::undo::ended_attempts::retain_flow(tx, flow_id, None)?;
    crate::cards::enqueue_withdrawals(
        tx,
        basal_host::consent::InstallKind::Flow,
        "flow_id=?1 AND state='pending'",
        [flow_id],
    )?;
    tx.execute("DELETE FROM install_cards WHERE flow_id=?1", [flow_id])?;
    tx.execute("DELETE FROM installs WHERE flow_id=?1", [flow_id])?;
    tx.execute("DELETE FROM agent_move_pending WHERE flow_id=?1", [flow_id])?;
    Ok(())
}

/// Writes the catalog state this computer can retain, without importing
/// either a serving approval or a cached ensure reply.
fn write_catalog_copy(
    tx: &Transaction,
    copy: &Map<String, Value>,
    agent: &str,
    now: i64,
) -> rusqlite::Result<bool> {
    let id = copy["flow_id"].as_str();
    let package = copy["package"].as_str();
    let active = package_installed(tx, package)?;
    let removed_by = (!active).then_some("catalog");
    let kv_epoch = copy["kv_epoch"].as_i64().filter(|_| active);
    tx.execute(
        "INSERT INTO catalog_copies (flow_id,package,agent_id,intent,intent_seq,event_seq,kv_epoch,removed_by,params)
         VALUES (?1,?2,?3,'off',0,?4,?5,?6,?7)
         ON CONFLICT(package,agent_id) DO UPDATE SET intent='off',event_seq=MAX(event_seq,excluded.event_seq),
            event_state=NULL,kv_epoch=excluded.kv_epoch,removed_by=excluded.removed_by,params=excluded.params",
         params![id, package, agent, copy["event_seq"].as_i64(), kv_epoch, removed_by, copy.get("params").and_then(Value::as_str)],
    )?;
    if let Some(generation) = copy["generation"].as_i64() {
        tx.execute(
            "INSERT INTO catalog_ensure_generations (package,agent_id,generation,operation,reply) VALUES (?1,?2,?3,?4,NULL)
             ON CONFLICT(package,agent_id) DO UPDATE SET generation=excluded.generation,operation=excluded.operation
             WHERE excluded.generation>=catalog_ensure_generations.generation",
            params![package, agent, generation, copy["operation"].as_str()],
        )?;
    }
    tx.execute(
        "UPDATE catalog_ensure_generations SET reply=NULL WHERE package=?1 AND agent_id=?2",
        params![package, agent],
    )?;
    let flow = &copy["flow"];
    let disabled_by = flow["disabled_by"].as_str().filter(|_| active);
    let disabled_reason = flow["disabled_reason"]
        .as_str()
        .filter(|_| disabled_by.is_some());
    let disabled_at = flow["disabled_at"]
        .as_i64()
        .filter(|_| disabled_by.is_some());
    let state = if disabled_by.is_some() {
        "disabled"
    } else {
        "enabled"
    };
    let made_by = crate::packages::InstanceMaker::Module {
        module: basal_host::core_identity::CORE_MODULE,
    }
    .stored();
    // A cut with only an intent need not create a flow. If it replaces a
    // materialized local copy, keep that row as a stopped placeholder.
    tx.execute(
        "INSERT INTO flows (flow_id,owner,package,created_at,state,disabled_by,disabled_reason,disabled_at,
                            made_by,removed,removed_by,removed_at)
         SELECT ?1,?2,?3,COALESCE(?4,?10),?5,?6,?7,?8,?9,1,?11,?10
         WHERE ?4 IS NOT NULL OR EXISTS (SELECT 1 FROM flows WHERE flow_id=?1)
         ON CONFLICT(flow_id) DO UPDATE SET state=excluded.state,disabled_by=excluded.disabled_by,
           disabled_reason=excluded.disabled_reason,disabled_at=excluded.disabled_at,made_by=excluded.made_by,
           approved_version=NULL,first_approved_at=NULL,last_state_reset_at=NULL,
            state_epoch=excluded.state_epoch,scope_health=NULL,params=NULL,
           removed=1,removed_by=excluded.removed_by,removed_at=excluded.removed_at",
        params![id, agent, package, flow["created_at"].as_i64(), state, disabled_by, disabled_reason,
            disabled_at, made_by, now, removed_by],
    )?;
    Ok(active)
}

/// Whether the catalog has `package` installed here, so that a copy of it can
/// be taken over by a later ensure.
fn package_installed(conn: &Connection, package: Option<&str>) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM catalog_installs WHERE package=?1 AND installed=1)",
        [package],
        |r| r.get(0),
    )
}

/// The flow ids of the carried catalog copies whose package isn't installed on
/// this computer. [`activate`] ends each of them and doesn't keep its values.
pub fn copies_without_package(conn: &Connection, staged: &Staged) -> Result<Vec<String>> {
    let mut lost = Vec::new();
    for copy in staged.of_kind("catalog_copy") {
        if !package_installed(conn, copy["package"].as_str())? {
            lost.extend(copy["flow_id"].as_str().map(str::to_owned));
        }
    }
    Ok(lost)
}

/// The flow ids of the agent's catalog copies whose package was uninstalled
/// while a hold kept them as they were. The end of the hold ends each of them
/// and deletes its values ([`reopen`]), even if the package is back by then.
pub fn copies_to_detach(conn: &Connection, agent: &str) -> Result<Vec<String>> {
    // An uninstall also marks copies that had ended before. They lose nothing.
    let mut stmt = conn.prepare(
        "SELECT flow_id FROM catalog_copies WHERE agent_id=?1 AND removed_by IS NULL
           AND detach_generation IS NOT NULL ORDER BY flow_id",
    )?;
    Ok(stmt
        .query_map([agent], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?)
}

/// Writes a decoded stream as the agent's flows on this computer, in the
/// caller's transaction. The agent's tombstoned copy (a move back), its
/// archived copy (a restore from another archive than the one it holds),
/// a live copy that matches the last cut, or a live copy that was never used
/// ([`Local::Unused`]) is replaced. When no departure was recorded here, the
/// agent's own flows that the stream doesn't carry stay exactly as they are
/// ([`own_flows`]): no other computer has them. A flow that was
/// approved on the source arrives disabled by `move`, with its approved
/// version back to `validated`, and waits in `agent_move_pending`; any
/// other flow arrives in the source's own enable state.
///
/// A refusal leaves nothing written: the rows are written under a savepoint
/// that a refusal rolls back. Returns the fingerprint of what it wrote.
pub fn activate(
    tx: &Transaction,
    agent: &str,
    cut_id: &str,
    staged: &Staged,
    now_ms: i64,
) -> Result<std::result::Result<String, ActivateRefusal>> {
    activate_for_arrival(tx, agent, cut_id, staged, now_ms, ArrivalKind::Ordinary)
}

/// Like [`activate`], but a confirmed direct move replaces the entire unused
/// restored copy, including scripts that aren't in the cut. This also applies
/// when the cut carries no flows.
pub fn activate_for_arrival(
    tx: &Transaction,
    agent: &str,
    cut_id: &str,
    staged: &Staged,
    now_ms: i64,
    kind: ArrivalKind,
) -> Result<std::result::Result<String, ActivateRefusal>> {
    residence::changes::before(tx, agent, now_ms)?;
    tx.execute_batch("SAVEPOINT agent_move_activate")?;
    let outcome = write_staged(tx, agent, cut_id, staged, now_ms, kind);
    match &outcome {
        Ok(Ok(_)) => tx.execute_batch("RELEASE agent_move_activate")?,
        _ => tx.execute_batch("ROLLBACK TO agent_move_activate; RELEASE agent_move_activate")?,
    }
    outcome
}

fn write_staged(
    tx: &Transaction,
    agent: &str,
    cut_id: &str,
    staged: &Staged,
    now_ms: i64,
    kind: ArrivalKind,
) -> Result<std::result::Result<String, ActivateRefusal>> {
    use stream::{
        CALL, FLOW, GENERATION, HISTORY, INSTANCE, KV, POLICY, SCHEDULE, SNAPSHOT, VERSION, insert,
        values,
    };
    let restored = restored_use::read(tx, agent)?;
    if kind == ArrivalKind::DirectMove && restored == Some(RestoreUse::Used) {
        return Ok(Err(ActivateRefusal::Advanced));
    }
    let prior_hold = move_hold(tx, agent)?;
    let unused_restore_move =
        kind == ArrivalKind::DirectMove && restored == Some(RestoreUse::Unused);
    let replace_restored = unused_restore_move && prior_hold.is_none();
    // Ordinarily only a live run blocks activation: it can still commit
    // its kv overlay. An unused restore also needs every open outcome and
    // waiting card settled before its old copy can be discarded.
    if let Some(busy) = busy(tx, agent)?.filter(|b| replace_restored || b.code == "run_active") {
        return Ok(Err(ActivateRefusal::Busy(busy)));
    }
    if unused_restore_move && let Some(Hold::Frozen { cut_id }) = &prior_hold {
        // The outbound cut can still be transferred, even if its fingerprint
        // matches these rows. An incoming cut must not change the frozen copy.
        return Ok(Err(ActivateRefusal::Busy(Busy {
            code: "move_in_progress",
            reason: format!("another move of this agent (cut {cut_id}) has not finished"),
        })));
    }
    if restored == Some(RestoreUse::Used)
        || (!replace_restored && local_history(tx, agent)? == Local::Advanced)
    {
        return Ok(Err(ActivateRefusal::Advanced));
    }
    if let Some(collision) = collision(tx, agent, staged)? {
        return Ok(Err(ActivateRefusal::Collision(collision)));
    }
    let recorded = replacement::take_arrival(tx, cut_id)?;
    let incoming: BTreeSet<String> = staged.flow_ids().into_iter().collect();
    replacement::clear_replaced_intents(tx, agent, &incoming, recorded)?;
    // Settle local detaches before writing the incoming copy's values.
    let departed = matches!(prior_hold, Some(Hold::Moved { .. } | Hold::Archived { .. }));
    if departed {
        catalog_copies::finish_deferred_detaches(tx, agent, now_ms)?;
    }
    if !matches!(prior_hold, Some(Hold::Moved { .. })) {
        catalog_copies::release_agent_copies(tx, agent, now_ms)?;
    }
    tx.execute(
        "UPDATE catalog_copies SET removed_by='catalog',kv_epoch=NULL WHERE agent_id=?1",
        [agent],
    )?;
    let rejected = |m: String| Ok(Err(ActivateRefusal::Rejected(m)));
    let old: Vec<String> = {
        let mut stmt = tx.prepare(AGENT_FLOWS)?;
        stmt.query_map([agent], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?
    };
    // A recorded departure or a replaceable restore makes the incoming cut
    // authoritative for the whole set. Otherwise keep scripts that only
    // ever lived here.
    let own: BTreeSet<String> = if departed || replace_restored {
        BTreeSet::new()
    } else {
        let mut stmt = tx.prepare(&own_flows())?;
        stmt.query_map([agent], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?
    };
    // An older cut can bring an instance from an earlier lifetime. Going back to
    // its numbers would give a later lifetime or event one that this computer
    // has already used: the setup run would be taken for one that ran before,
    // and readers would skip the event. A tombstone keeps its instance's row, so
    // this covers a move back too.
    let used: BTreeMap<String, [(&str, i64); 2]> = {
        let mut stmt = tx.prepare(&format!(
            "SELECT flow_id,incarnation,seq FROM template_instances WHERE flow_id IN ({AGENT_FLOWS})"
        ))?;
        stmt.query_map([agent], |r| {
            Ok((r.get(0)?, [("incarnation", r.get(1)?), ("seq", r.get(2)?)]))
        })?
        .collect::<rusqlite::Result<_>>()?
    };
    for flow in &old {
        if own.contains(flow) && !incoming.contains(flow) {
            continue;
        }
        clear_old_copy(tx, flow, now_ms)?;
        if recorded {
            crate::replacement_stop::clear_returned(tx, flow)?;
        } else {
            crate::replacement_stop::clear(tx, flow)?;
        }
        if !incoming.contains(flow) {
            // A flow of the agent here that the incoming copy doesn't carry:
            // its versions are gone with the old copy, so it ends removed
            // rather than enabled with nothing to run. A Catalog detach can
            // leave the restore's stop behind. Mark that row replaced too,
            // so a later copy approval lifts the stop the move gives it.
            tx.execute(
                &format!(
                    "UPDATE flows SET owner=?2, state='disabled', \
                     disabled_by=CASE WHEN {STOPPED_BY_PERSON} THEN disabled_by ELSE ?3 END, \
                     disabled_reason=CASE WHEN {STOPPED_BY_PERSON} THEN disabled_reason ELSE '{REPLACED_REASON}' END, \
                     disabled_at=CASE WHEN {STOPPED_BY_PERSON} THEN disabled_at ELSE ?4 END, \
                     approved_version=NULL, removed=1, removed_by=?5, removed_at=?4
                     WHERE flow_id=?1 AND (removed_by IS NOT 'catalog' OR disabled_by='operator:restore')"
                ),
                params![flow, agent, MOVE_ACTOR, now_ms, REPLACED],
            )?;
        }
    }
    tx.execute(
        "DELETE FROM instance_generations WHERE agent_id=?1",
        [agent],
    )?;
    let mut dropped_kv = BTreeSet::new();
    for copy in staged.of_kind("catalog_copy") {
        let id = copy["flow_id"].as_str().unwrap_or_default();
        let package = copy["package"].as_str().unwrap_or_default();
        match crate::packages::check_instance_id(tx, id, package, agent) {
            Ok(_) => {}
            Err(crate::packages::PackageError::Store(error)) => return Err(error),
            Err(_) => return rejected(format!("catalog copy {id} conflicts with a local flow")),
        }
        match write_catalog_copy(tx, copy, agent, now_ms) {
            Ok(true) if recorded => replacement::stop_arriving_copy(tx, id, now_ms)?,
            Ok(true) => {}
            Ok(false) => {
                dropped_kv.insert(id);
            }
            Err(error) => return Ok(Err(sql_error(error))),
        }
    }
    let instance_ends: BTreeMap<&str, i64> = staged
        .of_kind("instance")
        .filter_map(|instance| {
            Some((
                instance["flow_id"].as_str()?,
                instance["expires_at"].as_i64()?,
            ))
        })
        .collect();
    for flow in staged.of_kind("flow") {
        let id = flow["flow_id"].as_str().unwrap_or_default();
        let source_state = json!({
            "state": flow["state"],
            "disabled_by": flow["disabled_by"],
            "disabled_reason": flow["disabled_reason"],
            "disabled_at": flow["disabled_at"],
        });
        let approved = flow["approved_version"].as_i64();
        let package = flow["package"].as_str();
        let instance_ends_at = instance_ends.get(id).copied();
        // The version and hash the source approved must be approved locally
        // before the flow runs here. A template instance that already ended
        // has nothing left to run, so it waits for nothing.
        let waits: Option<(i64, String)> = match (approved, package) {
            (Some(_), Some(_))
                if instance_ends_at
                    .is_some_and(|at| at <= now_ms || flow["removed"].as_i64() == Some(1)) =>
            {
                None
            }
            (Some(v), Some(_)) => flow["package_code_hash"]
                .as_str()
                .map(str::to_owned)
                .or_else(|| instance_ends_at.map(|_| stream::hex(&UNKNOWN_HASH)))
                .map(|h| (v, h)),
            (Some(v), None) => flow["versions"]
                .as_array()
                .into_iter()
                .flatten()
                .find(|x| x["version"].as_i64() == Some(v))
                .and_then(|x| x["code_hash"].as_str().map(|h| (v, h.to_owned()))),
            (None, _) => None,
        };
        let mut row = match values(
            flow,
            FLOW,
            &[
                "kind",
                "versions",
                "policies",
                "schedule",
                "package_code_hash",
            ],
            "flow",
        ) {
            Ok(row) => row,
            Err(m) => return rejected(m),
        };
        let set = |row: &mut Vec<SqlValue>, column: &str, value: SqlValue| {
            let at = FLOW
                .iter()
                .position(|(n, _)| *n == column)
                .expect("a listed flow column");
            row[at] = value;
        };
        if waits.is_some() {
            set(&mut row, "state", SqlValue::Text("disabled".into()));
            set(&mut row, "disabled_by", SqlValue::Text(MOVE_ACTOR.into()));
            set(
                &mut row,
                "disabled_reason",
                SqlValue::Text("moved_pending_approval".into()),
            );
            set(&mut row, "disabled_at", SqlValue::Integer(now_ms));
            if package.is_none() {
                set(&mut row, "approved_version", SqlValue::Null);
            }
        }
        let names: Vec<&str> = FLOW.iter().map(|(n, _)| *n).collect();
        let updates = names
            .iter()
            .skip(1)
            .map(|n| format!("{n}=excluded.{n}"))
            .collect::<Vec<_>>()
            .join(",");
        let marks = (1..=names.len())
            .map(|i| format!("?{i}"))
            .collect::<Vec<_>>()
            .join(",");
        if let Err(error) = tx.execute(
            &format!("INSERT INTO flows ({}) VALUES ({marks}) ON CONFLICT(flow_id) DO UPDATE SET {updates},scope_health=NULL", names.join(",")),
            rusqlite::params_from_iter(row),
        ) {
            return Ok(Err(sql_error(error)));
        }
        for version in flow["versions"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_object)
        {
            let mut row = match values(version, VERSION, &[], "version") {
                Ok(row) => row,
                Err(m) => return rejected(m),
            };
            if version["state"] == "approved" {
                // Approval doesn't move with the bytes: this computer must
                // approve the version before it can run here.
                for (column, value) in [
                    ("state", SqlValue::Text("validated".into())),
                    ("approval_ref", SqlValue::Null),
                    ("approved_at", SqlValue::Null),
                    ("approval_kind", SqlValue::Null),
                    ("approval_rule", SqlValue::Null),
                ] {
                    let at = VERSION
                        .iter()
                        .position(|(n, _)| *n == column)
                        .expect("a listed version column");
                    row[at] = value;
                }
            }
            if let Err(error) = insert(
                tx,
                "INSERT",
                "installs",
                VERSION,
                row,
                &[("flow_id", SqlValue::Text(id.into()))],
            ) {
                return Ok(Err(ActivateRefusal::Rejected(error.to_string())));
            }
        }
        for policy in flow["policies"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_object)
        {
            let row = match values(policy, POLICY, &[], "policy") {
                Ok(row) => row,
                Err(m) => return rejected(m),
            };
            if let Err(error) = insert(
                tx,
                "INSERT",
                "install_tool_policies",
                POLICY,
                row,
                &[("flow_id", SqlValue::Text(id.into()))],
            ) {
                return Ok(Err(ActivateRefusal::Rejected(error.to_string())));
            }
        }
        if let Some(schedule) = flow["schedule"].as_object() {
            let mut row = match values(schedule, SCHEDULE, &[], "schedule") {
                Ok(row) => row,
                Err(m) => return rejected(m),
            };
            if waits.is_some() || recorded {
                // Keep the next due time without activating the schedule. A
                // pending move approval or a replacement stop holds the flow off.
                let at = SCHEDULE
                    .iter()
                    .position(|(n, _)| *n == "state")
                    .expect("state column");
                row[at] = SqlValue::Text("disabled".into());
            }
            if let Err(error) = insert(
                tx,
                "INSERT",
                "schedules",
                SCHEDULE,
                row,
                &[
                    ("flow_id", SqlValue::Text(id.into())),
                    ("updated_at", SqlValue::Integer(now_ms)),
                ],
            ) {
                return Ok(Err(ActivateRefusal::Rejected(error.to_string())));
            }
        }
        if let Some((version, hash)) = waits {
            let Some(hash) = stream::unhex(&hash) else {
                return rejected(format!("flow {id} carries an unreadable code hash"));
            };
            tx.execute(
                "INSERT INTO agent_move_pending(flow_id,agent_id,cut_id,version,code_hash,restore,since,retry_at) VALUES (?1,?2,?3,?4,?5,?6,?7,?7)",
                params![id, agent, cut_id, version, hash, source_state.to_string(), now_ms],
            )?;
        }
        if recorded {
            replacement::stop_arriving_copy(tx, id, now_ms)?;
        }
    }
    for (kind, table, columns) in [
        ("instance", "template_instances", INSTANCE),
        ("generation", "instance_generations", GENERATION),
        ("kv", "kv", KV),
    ] {
        for record in staged.of_kind(kind) {
            if kind == "kv"
                && record["flow_id"]
                    .as_str()
                    .is_some_and(|id| dropped_kv.contains(id))
            {
                continue;
            }
            let row = if kind == "instance" {
                stream::instance_values(record)
            } else {
                values(record, columns, &["kind"], kind)
            };
            let mut row = match row {
                Ok(row) => row,
                Err(m) => return rejected(m),
            };
            if kind == "instance"
                && let Some(used) = record["flow_id"].as_str().and_then(|id| used.get(id))
            {
                for (column, floor) in used {
                    let at = columns
                        .iter()
                        .position(|(n, _)| n == column)
                        .expect("a listed instance column");
                    if let SqlValue::Integer(number) = &mut row[at] {
                        *number = (*number).max(*floor);
                    }
                }
            }
            let current_version = if kind == "instance" {
                let version = record["flow_id"]
                    .as_str()
                    .and_then(|id| staged.materialized_version(id));
                vec![(
                    "current_version",
                    version.map_or(SqlValue::Null, SqlValue::Integer),
                )]
            } else {
                Vec::new()
            };
            if let Err(error) = insert(tx, "INSERT", table, columns, row, &current_version) {
                return Ok(Err(ActivateRefusal::Rejected(error.to_string())));
            }
            if kind == "instance"
                && let Some(source) = record.get("creation_missing").and_then(Value::as_i64)
            {
                let id = record["flow_id"].as_str().expect("an inserted instance id");
                let incarnation: i64 = tx.query_row(
                    "SELECT incarnation FROM template_instances WHERE flow_id=?1",
                    [id],
                    |row| row.get(0),
                )?;
                tx.execute(
                    "INSERT INTO meta(key,value) VALUES (?1,?2)
                     ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                    params![
                        crate::templates::missing_creation_key(id),
                        incarnation.to_string()
                    ],
                )?;
                if source != incarnation {
                    // A repeated restore must check admission of the original
                    // creation trigger, not one derived from the local incarnation.
                    tx.execute(
                        "INSERT INTO meta(key,value) VALUES (?1,?2)
                         ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                        params![
                            crate::templates::creation_source_key(id),
                            format!("{incarnation}:{source}")
                        ],
                    )?;
                }
            }
        }
    }
    for record in staged.of_kind("snapshot") {
        let row = match values(record, SNAPSHOT, &["kind"], "snapshot") {
            Ok(row) => row,
            Err(m) => return rejected(m),
        };
        // The code hash names the exact bytes, so a snapshot already here
        // under the same flow, version and hash is the same snapshot.
        let present: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM run_snapshots WHERE flow_id=?1 AND flow_version=?2 AND lower(hex(code_hash))=?3)",
            params![record["flow_id"].as_str(), record["flow_version"].as_i64(), record["code_hash"].as_str()],
            |r| r.get(0),
        )?;
        if !present && let Err(error) = insert(tx, "INSERT", "run_snapshots", SNAPSHOT, row, &[]) {
            return rejected(format!("a run snapshot: {error}"));
        }
    }
    let mut highest_admit_seq = 0i64;
    for record in staged.of_kind("history") {
        let row = match values(record, HISTORY, &["kind", "code_hash", "calls"], "history") {
            Ok(row) => row,
            Err(m) => return rejected(m),
        };
        let hash =
            stream::unhex(record["code_hash"].as_str().unwrap_or_default()).unwrap_or_default();
        let snapshot: Option<i64> = tx
            .query_row(
                "SELECT snapshot_id FROM run_snapshots WHERE flow_id=?1 AND flow_version=?2 AND code_hash=?3",
                params![record["flow_id"].as_str(), record["flow_version"].as_i64(), hash],
                |r| r.get(0),
            )
            .optional()?;
        let Some(snapshot) = snapshot else {
            return rejected(format!(
                "run {} names a snapshot the cut doesn't carry",
                record["run_id"]
            ));
        };
        let run_id = record["run_id"].as_str().unwrap_or_default().to_owned();
        highest_admit_seq = highest_admit_seq.max(record["admit_seq"].as_i64().unwrap_or(0));
        // Admission looks for a trigger's tombstone, not for its history. A
        // provider can send an event again after the move, and without the
        // tombstone this computer would run it a second time.
        crate::run_retention::tombstone_trigger(
            tx,
            record["flow_id"].as_str().unwrap_or_default(),
            record["trigger_id"].as_str().unwrap_or_default(),
            &run_id,
            record["ended_at"].as_i64().unwrap_or(now_ms),
        )?;
        // A run id embeds the store that admitted it, so one already here
        // is the same run: keep the copy this computer has. Any other row
        // the store refuses is a fault in the moved data, never skipped.
        let present: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM run_history WHERE run_id=?1)",
            [&run_id],
            |r| r.get(0),
        )?;
        if present {
            continue;
        }
        if let Err(error) = insert(
            tx,
            "INSERT",
            "run_history",
            HISTORY,
            row,
            &[("snapshot_id", SqlValue::Integer(snapshot))],
        ) {
            return rejected(format!("run {run_id}: {error}"));
        }
        for call in record["calls"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_object)
        {
            let row = match values(call, CALL, &[], "call") {
                Ok(row) => row,
                Err(m) => return rejected(m),
            };
            if let Err(error) = insert(
                tx,
                "INSERT",
                "run_calls",
                CALL,
                row,
                &[("run_id", SqlValue::Text(run_id.clone()))],
            ) {
                return Ok(Err(ActivateRefusal::Rejected(error.to_string())));
            }
        }
    }
    // Moved runs keep the admission order they had on the source. Runs this
    // computer admits from now on must come after them, or "latest run" and
    // failure streaks would read moved runs as newer than local ones. The
    // counter is shared with planned schedule fires, which only need it to
    // grow.
    if highest_admit_seq > 0 {
        tx.execute(
            "INSERT INTO meta(key,value) VALUES('next_run',?1) ON CONFLICT(key) DO UPDATE \
             SET value=CAST(MAX(CAST(meta.value AS INTEGER),CAST(excluded.value AS INTEGER)) AS TEXT)",
            [(highest_admit_seq + 1).to_string()],
        )?;
    }
    tx.execute(
        "DELETE FROM agent_move_holds WHERE agent_id=?1 AND kind IN ('moved','archived')",
        [agent],
    )?;
    residence::receipt::clear(tx, agent)?;
    catalog_use::request_sync(tx)?;
    restored_use::clear_in_tx(tx, agent)?;
    home_wait::clear_in_tx(tx, agent)?;
    Ok(Ok(fingerprint(tx, agent)?))
}

/// A moved flow waiting for this computer's approval.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Pending {
    pub flow_id: String,
    pub agent: String,
    pub version: u32,
    pub code_hash: [u8; 32],
    /// The flow's template or package, for an instance.
    pub package: Option<String>,
    pub since_ms: i64,
}

/// Pending moved flows, oldest first; only `flow_id` when given.
pub fn pending(conn: &Connection, flow_id: Option<&str>) -> Result<Vec<Pending>> {
    let mut stmt = conn.prepare(
        "SELECT p.flow_id,p.agent_id,p.version,p.code_hash,f.package,p.since FROM agent_move_pending p \
         JOIN flows f USING(flow_id) WHERE ?1 IS NULL OR p.flow_id=?1 ORDER BY p.since,p.flow_id",
    )?;
    let rows = stmt
        .query_map([flow_id], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, u32>(2)?,
                r.get::<_, Vec<u8>>(3)?,
                r.get::<_, Option<String>>(4)?,
                r.get::<_, i64>(5)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    rows.into_iter()
        .map(|(flow_id, agent, version, hash, package, since_ms)| {
            Ok(Pending {
                flow_id,
                agent,
                version,
                code_hash: crate::model::digest(hash)?,
                package,
                since_ms,
            })
        })
        .collect()
}

/// Whether this computer's catalog serves the exact template version that a
/// moved instance waits for. As for an instance created here, the version may
/// have been replaced by a newer one, while some version is still installed.
pub(crate) fn catalog_version_serves(
    conn: &Connection,
    flow_id: &str,
    version: u32,
    code_hash: &[u8; 32],
) -> Result<bool> {
    standing::catalog_serves_move(conn, flow_id, version, code_hash)
}

enum TemplateMoveBlock {
    NeedsCheck,
    Lifetime(waiting::Reason),
}

/// Reads the lifetime from the locally approved manifest, even if the source
/// didn't send a hash. Place settings still need the worker's checks: the place
/// could be missing or belong to no project yet.
fn template_move_block(
    conn: &Connection,
    pending: &Pending,
    package: &str,
    version: u32,
    from_catalog: bool,
    now: i64,
) -> Result<Option<TemplateMoveBlock>> {
    use crate::templates::{Parameter, check_moved_lifetime, declarations, policy};
    let table = if from_catalog {
        "catalog_installs"
    } else {
        "package_versions"
    };
    let instance: Option<(i64, Option<String>)> = conn
        .query_row(
            &format!(
                "SELECT t.expires_at,p.manifest FROM template_instances t
                 LEFT JOIN {table} p ON p.package=?2 AND p.version=?3 WHERE t.flow_id=?1"
            ),
            params![pending.flow_id, package, version],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let Some((end, manifest)) = instance else {
        return Ok(None); // A persona-managed copy doesn't have a template lifetime.
    };
    let Some(manifest) =
        manifest.and_then(|text| crate::manifest::Manifest::parse_stored(&text).ok())
    else {
        return Ok(Some(TemplateMoveBlock::NeedsCheck));
    };
    let Ok(limit) = policy(&manifest).and_then(|policy| policy.lifetime()) else {
        return Ok(Some(TemplateMoveBlock::NeedsCheck));
    };
    if let Err(refusal) = check_moved_lifetime(end, limit, now, version == pending.version) {
        return Ok(Some(TemplateMoveBlock::Lifetime(waiting::lifetime_reason(
            refusal,
        ))));
    }
    let requires_check = declarations(&manifest).map_or(true, |settings| {
        settings
            .values()
            .any(|setting| matches!(setting, Parameter::Path { .. } | Parameter::Repo { .. }))
    });
    Ok(requires_check.then_some(TemplateMoveBlock::NeedsCheck))
}

/// Makes pending moved flows due for a check now: all of them (`None`), one
/// flow, or every instance of one template or package. Copied waits are retired.
pub fn recheck(
    tx: &Transaction,
    flow_id: Option<&str>,
    package: Option<&str>,
    now_ms: i64,
) -> Result<usize> {
    Ok(tx.execute(
        &format!(
            "UPDATE agent_move_pending SET retry_at=?3,retries=0 WHERE (?1 IS NULL OR flow_id=?1)
               AND (?2 IS NULL OR flow_id IN (SELECT flow_id FROM flows WHERE package=?2))
               AND NOT {}",
            copied_pending("restore")
        ),
        params![flow_id, package, now_ms],
    )?)
}

/// SQL predicate on a pending row's `restore` column; only a JSON boolean
/// written locally retires the wait.
pub(crate) fn copied_pending(restore: &str) -> String {
    format!("json_type({restore},'$.{COPIED_PENDING}') IS 'true'")
}

/// When the next pending check falls due, if any is scheduled.
pub fn next_check_at(conn: &Connection) -> Result<Option<i64>> {
    Ok(conn.query_row(
        &format!(
            "SELECT MIN(retry_at) FROM agent_move_pending WHERE retry_at IS NOT NULL AND NOT {}",
            copied_pending("restore")
        ),
        [],
        |r| r.get(0),
    )?)
}

/// How long after its arrival a flow still makes up for the times that passed
/// while it waited here, and how long its agent is still told that it waits.
pub(crate) const LONG_WAIT_MS: i64 = 7 * 24 * 60 * 60 * 1000;

pub(crate) fn waited_long(since_ms: i64, now_ms: i64) -> bool {
    now_ms.saturating_sub(since_ms) > LONG_WAIT_MS
}

/// The due time of the only run of a flow whose schedule fires once, while that
/// run is still to come or owed.
fn only_run_at(conn: &Connection, flow_id: &str) -> Result<Option<i64>> {
    let Some(row) = crate::schedule::table::load(conn, flow_id)? else {
        return Ok(None);
    };
    let once = matches!(row.compiled()?.when, crate::schedule::When::At { .. });
    Ok(row
        .next_due
        .filter(|_| once)
        .map(crate::schedule::table::to_ms))
}

/// Ends an instance now if it has waited long and the time of its only run is so
/// long past that the run doesn't come any more. Otherwise the instance would
/// stay without anything to do until its own end, and only then would its agent
/// hear that it expired without a run.
fn end_if_too_late(tx: &Transaction, flow_id: &str, since_ms: i64, now_ms: i64) -> Result<()> {
    if !waited_long(since_ms, now_ms) {
        return Ok(());
    }
    let at = match only_run_at(tx, flow_id) {
        Ok(at) => at,
        // One unreadable schedule must not fail the check of all the others.
        Err(CoreError::Corrupt(_) | CoreError::Invalid(_)) => None,
        Err(error) => return Err(error),
    };
    if at.is_some_and(|at| now_ms.saturating_sub(at) > crate::templates::LATE_RUN_MS) {
        tx.execute(
            &format!(
                "UPDATE template_instances SET expires_at=?2 WHERE flow_id=?1 AND expires_at>?2 AND {}",
                not_held("template_instances.flow_id")
            ),
            params![flow_id, now_ms],
        )?;
    }
    Ok(())
}

/// Starts the stopped schedule of a flow that goes on after a move. It keeps the
/// due time that it came with, so `missed` applies to the time the move took.
/// After a long wait nobody expects those runs any more, so the schedule goes on
/// from now. Only a run that comes once is still owed, as long as it would be
/// after a computer was off.
fn start_schedule(
    tx: &Transaction,
    flow_id: &str,
    since_ms: i64,
    now_ms: i64,
    copied: bool,
) -> Result<()> {
    if copied && only_run_at(tx, flow_id)?.is_none() {
        use crate::schedule::table;
        table::disable_at_ms(tx, flow_id, now_ms)?;
        table::enable(tx, flow_id, table::from_ms(now_ms, "restored move start")?)?;
        return crate::template_events::enqueue_rescheduled(tx, flow_id, now_ms);
    }
    if waited_long(since_ms, now_ms)
        && !only_run_at(tx, flow_id)?
            .is_some_and(|at| now_ms.saturating_sub(at) <= crate::templates::LATE_RUN_MS)
    {
        let now = jiff::Timestamp::from_millisecond(now_ms)
            .map_err(|e| CoreError::Invalid(e.to_string()))?;
        crate::schedule::table::enable(tx, flow_id, now)?;
        // No fire follows that would announce the new due time.
        return crate::template_events::enqueue_rescheduled(tx, flow_id, now_ms);
    }
    tx.execute(
        "UPDATE schedules SET state='active',updated_at=?2 WHERE flow_id=?1",
        params![flow_id, now_ms],
    )?;
    Ok(())
}

/// A moved flow is approved here: restore the source's enable state unless a
/// local pause still holds it off. Its schedule follows [`start_schedule`]. A
/// pause for a lost permission ends, because the permission belongs to one computer and
/// nothing would check for it here. Nothing changes when the flow isn't waiting,
/// or when someone else has disabled or enabled it since it arrived.
pub fn lift_move(tx: &Transaction, flow_id: &str, now_ms: i64) -> Result<bool> {
    lift_move_inner(tx, flow_id, now_ms, false)
}

fn lift_move_inner(
    tx: &Transaction,
    flow_id: &str,
    now_ms: i64,
    keep_copied_paused: bool,
) -> Result<bool> {
    let waiting: Option<(String, i64)> = tx
        .query_row(
            "SELECT restore,since FROM agent_move_pending WHERE flow_id=?1",
            [flow_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let Some((restore, since_ms)) = waiting else {
        return Ok(false);
    };
    tx.execute("DELETE FROM agent_move_pending WHERE flow_id=?1", [flow_id])?;
    let still_moved: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM flows WHERE flow_id=?1 AND state='disabled' AND disabled_by=?2)",
        params![flow_id, MOVE_ACTOR],
        |r| r.get(0),
    )?;
    if !still_moved {
        return Ok(true);
    }
    let restore: Map<String, Value> = serde_json::from_str(&restore)
        .map_err(|e| CoreError::Corrupt(format!("move restore of {flow_id}: {e}")))?;
    let copied = restore.get(COPIED_PENDING).and_then(Value::as_bool) == Some(true);
    if copied
        && let Some(floor) = crate::restore_at_rest::event_floor::correct_flow(tx, flow_id, now_ms)?
    {
        match crate::restore_at_rest::end_reminder_before_floor(tx, flow_id, floor, now_ms) {
            Ok(true) => return Ok(true),
            // An unreadable schedule remains stopped; other approvals can still proceed.
            Err(CoreError::Corrupt(_) | CoreError::Invalid(_)) => return Ok(true),
            Ok(false) => {}
            Err(error) => return Err(error),
        }
    }
    if restore.get("state").and_then(Value::as_str) == Some("enabled") {
        if keep_copied_paused && copied && crate::replacement_stop::read(tx, flow_id)?.is_none() {
            // Package reconciliation can settle the version but cannot resume a restored copy.
            tx.execute(
                "UPDATE flows SET disabled_by=?2,disabled_reason='restored',disabled_at=?3 WHERE flow_id=?1",
                params![flow_id, crate::restore_at_rest::RESTORE_HOLD, now_ms],
            )?;
            crate::schedule::table::disable_at_ms(tx, flow_id, now_ms)?;
            return Ok(true);
        }
        let change = crate::install::restore_enable_flag(tx, flow_id, now_ms)?;
        // An instance that ended while it waited keeps its schedule stopped.
        if !crate::packages::removed(tx, flow_id)? {
            end_if_too_late(tx, flow_id, since_ms, now_ms)?;
            if change == crate::install::EnableChange::Enabled {
                match start_schedule(tx, flow_id, since_ms, now_ms, copied) {
                    // One unreadable schedule stays stopped. It must not fail the
                    // check of all the others.
                    Ok(()) | Err(CoreError::Corrupt(_) | CoreError::Invalid(_)) => {}
                    Err(error) => return Err(error),
                }
            }
        }
    } else {
        let by = restore.get("disabled_by").and_then(Value::as_str);
        let reason = restore.get("disabled_reason").and_then(Value::as_str);
        if copied
            && (by == Some(crate::persona_off::DISABLED_BY)
                || matches!(by, Some("basal" | "core")) && reason == Some("grant_lost"))
        {
            tx.execute(
                "UPDATE flows SET disabled_by=?2,disabled_reason='restored',disabled_at=?3 WHERE flow_id=?1",
                params![flow_id, crate::restore_at_rest::RESTORE_HOLD, now_ms],
            )?;
            return Ok(true);
        }
        tx.execute(
            "UPDATE flows SET disabled_by=?2,disabled_reason=?3,disabled_at=?4 WHERE flow_id=?1",
            params![
                flow_id,
                by,
                reason,
                restore
                    .get("disabled_at")
                    .and_then(Value::as_i64)
                    .unwrap_or(now_ms)
            ],
        )?;
        match crate::grant_loss::resume_under_new_approval(tx, flow_id, now_ms) {
            // One flow with unreadable data must not fail the check of all the
            // others.
            Ok(_) | Err(CoreError::Corrupt(_) | CoreError::Invalid(_)) => {}
            Err(error) => return Err(error),
        }
        if crate::replacement_stop::read(tx, flow_id)?.is_some() {
            crate::schedule::table::disable_at_ms(tx, flow_id, now_ms)?;
        }
    }
    Ok(true)
}

/// Ends the wait of a moved instance that a repeated `flow.instantiate`
/// points at a version approved here, whichever version the source ran.
/// The caller has checked that approval in this transaction
/// and saved the version on the flow. Call this before replacing the
/// schedule: due times that passed during the move are then owed under
/// `missed`, as when any running instance changes version, unless the instance
/// waited too long (see [`start_schedule`]).
///
/// `reopened` says the call also brings back a removed or expired instance.
/// Its schedule then stays stopped for the caller to resume from now, so the
/// time it spent ended never becomes catch-up work.
pub(crate) fn lift_reissued(
    tx: &Transaction,
    flow_id: &str,
    reopened: bool,
    now_ms: i64,
) -> Result<()> {
    lift_reissued_inner(tx, flow_id, reopened, now_ms, true)
}

/// The package reconciler can settle the move with an approved version, but
/// only an explicit Resume should start a restored copy after reconciliation.
pub(crate) fn lift_ensured(
    tx: &Transaction,
    flow_id: &str,
    reopened: bool,
    now_ms: i64,
) -> Result<()> {
    lift_reissued_inner(tx, flow_id, reopened, now_ms, true)
}

fn lift_reissued_inner(
    tx: &Transaction,
    flow_id: &str,
    reopened: bool,
    now_ms: i64,
    keep_copied_paused: bool,
) -> Result<()> {
    if lift_move_inner(tx, flow_id, now_ms, keep_copied_paused)? && reopened {
        let now = jiff::Timestamp::from_millisecond(now_ms)
            .map_err(|e| CoreError::Invalid(e.to_string()))?;
        crate::schedule::table::disable(tx, flow_id, now)?;
    }
    Ok(())
}

/// Undoes the stop that a move gave a flow which the incoming copy didn't carry
/// (`removed_by` is [`REPLACED`]), because the flow is started here again. A
/// person's own stop stays.
pub(crate) fn lift_replaced(tx: &Transaction, flow_id: &str, now_ms: i64) -> Result<()> {
    let by = crate::install::flow(tx, flow_id)?.and_then(|flow| flow.disabled_by);
    if by.as_deref() == Some(MOVE_ACTOR) {
        crate::install::restore_enable_flag(tx, flow_id, now_ms)?;
    }
    Ok(())
}

/// The flows that started again here after a move had replaced them, but still
/// carry the stop that the move gave them, each with whether it is an instance
/// whose lifetime has passed. An earlier build brought back a flow without
/// lifting that stop. Nobody can lift such a stop in the apps. The flows of an
/// agent that is being moved or is archived are left out, because their rows
/// must not change.
fn still_stopped_as_replaced(conn: &Connection, now_ms: i64) -> Result<Vec<(String, bool)>> {
    Ok(conn
        .prepare(&format!(
            "SELECT f.flow_id, EXISTS(SELECT 1 FROM template_instances t
                 WHERE t.flow_id=f.flow_id AND t.expires_at<=?3)
             FROM flows f WHERE f.state='disabled' AND f.disabled_by=?1 AND f.disabled_reason=?2
               AND f.removed=0 AND f.agent_retirement IS NULL
               AND NOT EXISTS(SELECT 1 FROM agent_move_pending p WHERE p.flow_id=f.flow_id)
               AND NOT EXISTS(SELECT 1 FROM retired_agent_confirmations r WHERE r.agent_id=f.owner)
               AND {} AND NOT {} ORDER BY f.flow_id",
            not_held("f.flow_id"),
            crate::restore_at_rest::home_wait::blocks_execution_sql("f.flow_id")
        ))?
        .query_map(params![MOVE_ACTOR, REPLACED_REASON, now_ms], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })?
        .collect::<rusqlite::Result<_>>()?)
}

/// What one approval check of the moved flows found.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CheckReport {
    /// Flows approved here and put back in their source's enable state.
    pub approved: Vec<String>,
    /// Flows that still lack local approval; they wait for an approval change.
    pub waiting: Vec<String>,
}

impl crate::Runtime {
    /// Lifts the stop of each flow of [`still_stopped_as_replaced`]. A start does
    /// this. It writes only if there is such a flow, and lifts each stop once.
    pub(crate) fn lift_replaced_after_update(&self) -> Result<()> {
        let now = self.config().clock.now_ms();
        if self
            .store()
            .read(|conn| still_stopped_as_replaced(conn, now))?
            .is_empty()
        {
            return Ok(());
        }
        let at = jiff::Timestamp::from_millisecond(now)
            .map_err(|e| CoreError::Invalid(e.to_string()))?;
        self.store().write(|tx| {
            for (flow, over) in still_stopped_as_replaced(tx, now)? {
                // A persona that is switched off keeps the flow stopped, by its
                // own stop from now on.
                if crate::persona_off::keeps_stopped(tx, &flow, now)? {
                    continue;
                }
                let change = crate::install::restore_enable_flag(tx, &flow, now)?;
                if over || change != crate::install::EnableChange::Enabled {
                    continue;
                }
                match crate::schedule::table::enable(tx, &flow, at) {
                    // One unreadable schedule stays stopped. It must not keep
                    // Basal from starting.
                    Ok(_) | Err(CoreError::Corrupt(_) | CoreError::Invalid(_)) => {}
                    Err(error) => return Err(error),
                }
            }
            Ok(())
        })
    }

    /// Checks the local approval of all moved flows or just `flow_id`.
    pub fn check_moved_flows(&self, flow_id: Option<&str>) -> Result<CheckReport> {
        self.check_pending(flow_id, false)
    }

    /// Checks the pending moved flows whose check is due.
    pub fn check_due_moved_flows(&self) -> Result<CheckReport> {
        let now = self.config().clock.now_ms();
        if !self
            .store()
            .read(next_check_at)?
            .is_some_and(|at| at <= now)
        {
            return Ok(CheckReport::default());
        }
        self.check_pending(None, true)
    }

    /// Makes pending moved flows due now (see [`recheck`]) and wakes the
    /// engine to check them.
    pub fn recheck_moved_flows(&self, flow_id: Option<&str>, package: Option<&str>) -> Result<()> {
        // Most computers never receive a move: they answer from a read and
        // open no write transaction for every approval or instance event.
        let any: bool = self.store().read(|c| {
            Ok(c.query_row(
                &format!(
                    "SELECT EXISTS(SELECT 1 FROM agent_move_pending WHERE NOT {})",
                    copied_pending("restore")
                ),
                [],
                |r| r.get(0),
            )?)
        })?;
        if !any {
            return Ok(());
        }
        let now = self.config().clock.now_ms();
        let changed = self
            .store()
            .write(|tx| recheck(tx, flow_id, package, now))?;
        if changed > 0 {
            self.shared.signal.bump();
        }
        Ok(())
    }

    /// [`Self::recheck_moved_flows`] after an op that has already committed:
    /// a failure only delays the check (startup checks every waiting flow
    /// again), so it is logged rather than turned into the op's error.
    pub fn recheck_moved_flows_after(&self, flow_id: Option<&str>, package: Option<&str>) {
        if let Err(error) = self.recheck_moved_flows(flow_id, package) {
            tracing::warn!(target: "agent_move", ?flow_id, ?package, "scheduling a moved-flow approval check: {error}");
        }
    }

    fn check_pending(&self, flow_id: Option<&str>, due_only: bool) -> Result<CheckReport> {
        let now = self.config().clock.now_ms();
        let report = self.store().write(|tx| {
            let mut report = CheckReport::default();
            let mut can_check = tx.prepare(&format!(
                "SELECT NOT {} AND (?2 IS NULL OR COALESCE(retry_at<=?2,0))
                 FROM agent_move_pending WHERE flow_id=?1",
                copied_pending("restore")
            ))?;
            for p in pending(tx, flow_id)? {
                if !can_check.query_row(
                    params![p.flow_id, due_only.then_some(now)], |row| row.get::<_, bool>(0),
                )? {
                    continue;
                }
                let standing::MovementApproval { version, proof, from_catalog } =
                    standing::movement_approval(
                        tx, &p.flow_id, p.package.as_deref(), p.version, &p.code_hash,
                    )?;
                // Even if the source omitted the hash, the local template can
                // tell us whether this copy needs an end date.
                let blocked = match &p.package {
                    Some(package) if proof != standing::MoveProof::Missing => {
                        template_move_block(tx, &p, package, version, from_catalog, now)?
                    }
                    _ => None,
                };
                if proof == standing::MoveProof::Approved && blocked.is_none() {
                    if p.package.is_some() {
                        crate::packages::materialize_version(tx, &p.flow_id, version, now)?;
                    }
                    if from_catalog {
                        // The catalog's use index counts the instance here now.
                        catalog_use::request_sync(tx)?;
                    }
                    lift_move(tx, &p.flow_id, now)?;
                    if p.package.is_some() {
                        // The persona that names the flow may be off here.
                        crate::persona_off::reconcile_instance(tx, &p.flow_id, now)?;
                    }
                    report.approved.push(p.flow_id);
                } else {
                    if let Some(TemplateMoveBlock::Lifetime(reason)) = blocked {
                        waiting::save_reason(tx, &p.flow_id, &reason)?;
                    } else {
                        end_if_too_late(tx, &p.flow_id, p.since_ms, now)?;
                    }
                    // Without `checked_at`, the flow is due for a look by the
                    // worker that asks for approvals. What the last look
                    // found stays the answer until then.
                    tx.execute(
                        "UPDATE agent_move_pending SET checked_at=NULL,retry_at=NULL,retries=0 WHERE flow_id=?1",
                        [&p.flow_id],
                    )?;
                    report.waiting.push(p.flow_id);
                }
            }
            // An instance can come from a computer with an earlier build, and its
            // template can be installed here only later.
            crate::templates::raise_early_ends(tx, now)?;
            Ok(report)
        })?;
        if !report.approved.is_empty() {
            self.shared.signal.bump();
        }
        Ok(report)
    }

    /// Releases the agent's flows to `holder` (see [`release`]), then
    /// releases their route scopes and wakes the engine. The `on_commit`
    /// closure runs inside the same transaction, after the tombstone, so a
    /// caller's checkpoint commits with it.
    pub fn release_agent(
        &self,
        agent: &str,
        cut_id: &str,
        holder: &str,
        on_commit: impl FnOnce(&Transaction, &Released) -> Result<()>,
    ) -> Result<Released> {
        let now = self.config().clock.now_ms();
        let released = self.store().write(|tx| {
            let released = release(tx, agent, cut_id, holder, now)?;
            on_commit(tx, &released)?;
            Ok(released)
        })?;
        tracing::info!(
            target: "agent_move",
            agent,
            cut_id,
            holder,
            flows = released.flows.len(),
            queued_events = released.queued_events,
            "released the agent's flows; its backlogged events stay behind"
        );
        for flow in &released.flows {
            self.release_unused_flow_routes_for(flow)?;
        }
        self.shared.signal.bump();
        Ok(released)
    }

    /// Starts the creation runs that a hold held back, and wakes the engine
    /// after a freeze lifts or moved flows arrive, so waiting fires and queued
    /// events are admitted without delay. The overview's watches read again
    /// too, because reopening an archived agent gives its flows their actions
    /// back. So does the bus publisher, because messages to the agent waited
    /// for the end of the freeze.
    pub fn agent_move_changed(&self) {
        if let Err(error) = self.start_owed_creations() {
            // The move has already committed, and the next start tries again.
            tracing::warn!(target: "agent_move", %error, "starting the first runs that waited for the end of a move or archive failed");
        }
        self.shared.signal.bump();
        self.store().overview_changes().publish();
        self.store().overview_changes().publish_outbox();
    }

    /// Archives the agent's flows under `archive` (see [`archive`]). The
    /// `on_commit` closure runs inside the same transaction, after the hold,
    /// so a caller's checkpoint commits with it. The flows keep their routes:
    /// they stay installed and approved here, only held.
    pub fn archive_agent(
        &self,
        agent: &str,
        cut_id: &str,
        archive_id: &str,
        on_commit: impl FnOnce(&Transaction, &Released) -> Result<()>,
    ) -> Result<Released> {
        let now = self.config().clock.now_ms();
        let archived = self.store().write(|tx| {
            let archived = archive(tx, agent, cut_id, archive_id, now)?;
            on_commit(tx, &archived)?;
            Ok(archived)
        })?;
        // Only the hold changes, and SQLite's update hook, which wakes the
        // overview's watches and the bus publisher, doesn't report a table
        // without row ids.
        self.store().overview_changes().publish();
        self.store().overview_changes().publish_outbox();
        tracing::info!(
            target: "agent_move",
            agent,
            cut_id,
            archive = archive_id,
            flows = archived.flows.len(),
            queued_events = archived.queued_events,
            "archived the agent's flows; they stay here frozen and its backlogged events were discarded"
        );
        // The engine sends the withdrawals of the cards.
        self.shared.signal.bump();
        Ok(archived)
    }
}

#[cfg(test)]
#[path = "agent_move/tests.rs"]
mod tests;

#[cfg(test)]
#[path = "agent_move/catalog_tests.rs"]
mod catalog_tests;
