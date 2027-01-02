//! Applying fresh residence facts, without making calls under the store lock.

pub(crate) mod changes;
pub(super) mod receipt;

use basal_host::residence::{Location, LocationFacts};
use rusqlite::{Connection, OptionalExtension, Transaction, params};

use super::{Hold, Local, catch_up_hold_ended, hold};
use crate::{
    Result, SchedulerConfig,
    residence_epoch::{self, SavedEpoch},
    restore_at_rest::home_wait,
};

const PREFIX: &str = "residence:";
const ARCHIVED: &str = "residence:archived";
const UNKNOWN_HOLDER: &str = ":residence:unknown";

pub fn is_hold(hold: &Hold) -> bool {
    matches!(hold, Hold::Moved { cut_id, .. } if cut_id.starts_with(PREFIX))
}

/// A residence hold for an archived agent, rather than one hosted elsewhere.
pub fn is_archived_hold(hold: &Hold) -> bool {
    matches!(hold, Hold::Moved { cut_id, .. } if cut_id == ARCHIVED)
}

/// Computer ID for a residence hold, excluding the internal unknown marker.
pub fn holder_box(hold: &Hold) -> Option<&str> {
    match hold {
        Hold::Moved { holder, .. } if is_hold(hold) && holder != UNKNOWN_HOLDER => Some(holder),
        _ => None,
    }
}

pub(crate) fn hold_sql(alias: &str) -> String {
    format!("{alias}.kind='moved' AND {alias}.cut_id GLOB '{PREFIX}*'")
}

pub(crate) fn flow_held(conn: &Connection, flow: &str) -> Result<bool> {
    Ok(conn
        .prepare_cached(&format!("SELECT {}", super::held("?1", &hold_sql("hold"))))?
        .query_row([flow], |row| row.get(0))?)
}

// Match the move guards' effective owner, including a sole author with no owner.
const MEMBERS: &str = "
    SELECT a.agent_id FROM agent_move_flow_agents a JOIN flows f USING(flow_id)
      LEFT JOIN template_instances t USING(flow_id)
    WHERE f.removed=0 AND (t.expires_at IS NULL OR t.expires_at>?1)
    UNION SELECT agent_id FROM catalog_copies
      WHERE removed_by IS NULL AND (intent='on' OR version IS NOT NULL)
    UNION SELECT agent_id FROM agent_move_holds WHERE kind IN ('moved','archived')";

const PERSON: &str = "m.agent_id<>'' AND m.agent_id<>'operator' AND m.agent_id NOT GLOB 'local:*'
    AND NOT EXISTS(SELECT 1 FROM retired_agent_confirmations r WHERE r.agent_id=m.agent_id)";

pub fn members(conn: &Connection, now: i64) -> Result<Vec<String>> {
    Ok(conn
        .prepare_cached(&format!(
            "SELECT m.agent_id FROM ({MEMBERS}) m WHERE {PERSON} ORDER BY m.agent_id"
        ))?
        .query_map([now], |row| row.get(0))?
        .collect::<rusqlite::Result<_>>()?)
}

pub fn is_member(conn: &Connection, agent: &str, now: i64) -> Result<bool> {
    Ok(conn
        .prepare_cached(&format!(
            "SELECT EXISTS(SELECT 1 FROM ({MEMBERS}) m WHERE m.agent_id=?2 AND {PERSON})"
        ))?
        .query_row(params![now, agent], |row| row.get(0))?)
}

#[derive(Debug, PartialEq, Eq)]
struct Checkpoint {
    id: String,
    side: String,
    step: String,
    updated_at: i64,
}

fn latest_cut(conn: &Connection, agent: &str) -> Result<Option<Checkpoint>> {
    Ok(conn
        .prepare_cached(
            "SELECT cut_id,side,step,updated_at FROM agent_move_cuts WHERE agent_id=?1
         ORDER BY updated_at DESC,cut_id DESC LIMIT 1",
        )?
        .query_row([agent], |row| {
            Ok(Checkpoint {
                id: row.get(0)?,
                side: row.get(1)?,
                step: row.get(2)?,
                updated_at: row.get(3)?,
            })
        })
        .optional()?)
}

impl Checkpoint {
    fn source_in_progress(&self) -> bool {
        self.side == "source" && matches!(self.step.as_str(), "prepared" | "exported")
    }
}

pub(super) fn latest_source_in_progress(conn: &Connection, agent: &str) -> Result<Option<String>> {
    Ok(latest_cut(conn, agent)?
        .filter(Checkpoint::source_in_progress)
        .map(|row| row.id))
}

/// The facts that could make a residence answer obsolete while it is in flight.
#[derive(Debug, PartialEq, Eq)]
pub struct Snapshot {
    hold: Option<Hold>,
    held_at: Option<i64>,
    saved: Option<SavedEpoch>,
    home_wait: Option<String>,
    latest: Option<Checkpoint>,
}

pub fn snapshot(conn: &Connection, agent: &str) -> Result<Snapshot> {
    Ok(Snapshot {
        hold: hold(conn, agent)?,
        held_at: conn
            .prepare_cached("SELECT at FROM agent_move_holds WHERE agent_id=?1")?
            .query_row([agent], |row| row.get(0))
            .optional()?,
        saved: residence_epoch::read(conn, agent)?,
        home_wait: home_wait::recorded_wait(conn, agent)?,
        latest: latest_cut(conn, agent)?,
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Applied {
    /// The answer is no longer owed and there is no hold-ended wake.
    Settled,
    /// Keep a read owed; the transaction did not apply this answer.
    Outdated,
    /// A hold was placed or changed. Publish the new overview after commit.
    HoldChanged,
    /// A hold was lifted. Wake the engine and card filer after commit.
    HoldEnded,
}

/// A hold row has no rowid, so SQLite's ordinary overview hook cannot see it.
pub fn publish_hold_change(store: &crate::Store) {
    store.overview_changes().publish();
}

/// Apply a fresh answer to a serving store. The caller must pass the in-process
/// agent-data activity observed under its write guard, not wait for that operation.
pub fn apply(
    tx: &Transaction,
    agent: &str,
    before: &Snapshot,
    facts: &LocationFacts,
    agent_data_active: bool,
    now: i64,
    schedule: &SchedulerConfig,
) -> Result<Applied> {
    if !is_member(tx, agent, now)? {
        return Ok(Applied::Settled);
    }
    if agent_data_active || snapshot(tx, agent)? != *before {
        return Ok(Applied::Outdated);
    }
    if before.home_wait.is_some() || matches!(before.hold, Some(Hold::Frozen { .. })) {
        return Ok(Applied::Settled);
    }
    let cut = facts
        .cut_id
        .as_deref()
        .map(|id| super::cut(tx, id))
        .transpose()?
        .flatten()
        .filter(|cut| cut.agent.as_deref() == Some(agent));
    match &facts.location {
        Location::Here(0) | Location::Elsewhere(0) => Ok(Applied::Settled),
        Location::Here(epoch) => {
            if facts.moving
                || cut
                    .as_ref()
                    .is_some_and(|cut| cut.side == "receiver" && cut.step == "imported")
            {
                return Ok(Applied::Settled);
            }
            here(
                tx,
                agent,
                before,
                *epoch,
                (facts.cut_id.as_deref(), cut.as_ref()),
                now,
                schedule,
            )
        }
        Location::Elsewhere(epoch) => departed(
            tx,
            agent,
            before,
            Some(*epoch),
            facts.holder.as_deref(),
            cut.as_ref(),
            now,
        ),
        Location::Archived(_) => departed(tx, agent, before, None, None, cut.as_ref(), now),
    }
}

fn departed(
    tx: &Transaction,
    agent: &str,
    before: &Snapshot,
    epoch: Option<u64>,
    holder: Option<&str>,
    cut: Option<&super::Cut>,
    now: i64,
) -> Result<Applied> {
    if before.hold.as_ref().is_some_and(|hold| !is_hold(hold)) {
        residence_epoch::delete(tx, agent)?;
        return Ok(Applied::Settled);
    }
    if before.saved.is_some_and(|saved| saved.move_returned)
        && !cut.is_some_and(|cut| cut.step == "aborted")
    {
        residence_epoch::clear_move_returned(tx, agent)?;
    }
    let cut_id = epoch.map_or_else(|| ARCHIVED.to_owned(), |epoch| format!("{PREFIX}{epoch}"));
    let holder = holder
        .or_else(|| match &before.hold {
            Some(Hold::Moved {
                cut_id: prior,
                holder,
            }) if prior == &cut_id => Some(holder),
            _ => None,
        })
        .unwrap_or(UNKNOWN_HOLDER);
    let updated = tx.execute(
        "INSERT INTO agent_move_holds(agent_id,kind,cut_id,holder,at) VALUES (?1,'moved',?2,?3,?4)
         ON CONFLICT(agent_id) DO UPDATE SET cut_id=excluded.cut_id,holder=excluded.holder,at=excluded.at
         WHERE agent_move_holds.cut_id<>excluded.cut_id OR agent_move_holds.holder<>excluded.holder",
        params![agent, cut_id, holder, now],
    )?;
    Ok(if updated == 0 {
        Applied::Settled
    } else {
        Applied::HoldChanged
    })
}

fn here(
    tx: &Transaction,
    agent: &str,
    before: &Snapshot,
    epoch: u64,
    (cut_id, cut): (Option<&str>, Option<&super::Cut>),
    now: i64,
    schedule: &SchedulerConfig,
) -> Result<Applied> {
    let delta = before
        .saved
        .and_then(|saved| epoch.checked_sub(saved.epoch));
    let marked = before.saved.is_some_and(|saved| saved.move_returned);
    let Some(held) = &before.hold else {
        let missed_departure = match (delta, cut_id, cut) {
            (Some(d), None, _) => d > if marked { 2 } else { 1 },
            (Some(d), Some(_), None) => d > 0,
            _ => false,
        };
        if missed_departure {
            pause(tx, agent, now)?;
        }
        residence_epoch::record(tx, agent, epoch)?;
        return Ok(Applied::Settled);
    };
    if before
        .latest
        .as_ref()
        .is_some_and(Checkpoint::source_in_progress)
    {
        return Ok(Applied::Settled);
    }
    let residence = is_hold(held);
    if !residence && delta == Some(0) {
        return Ok(Applied::Settled);
    }
    let cut = match held {
        Hold::Moved { cut_id, .. } | Hold::Archived { cut_id, .. } => cut_id,
        Hold::Frozen { .. } => return Ok(Applied::Settled),
    };
    let refresh_cut = !residence && super::local(tx, agent)? != Local::Advanced;
    tx.execute("DELETE FROM agent_move_holds WHERE agent_id=?1", [agent])?;
    // Every change of a Fonso's home raises the epoch. The same one means that no
    // other computer had it meanwhile: it only rested here, for example while this
    // computer was out of the account. Its copies here are the newest, so they go on.
    let rested = residence && delta == Some(0);
    let aborted_move = residence && marked && cut_id.is_none() && matches!(delta, Some(1 | 2));
    if !(rested || aborted_move) {
        receipt::restore(tx, agent, cut, now)?;
        pause(tx, agent, now)?;
    }
    receipt::clear(tx, agent)?;
    catch_up_hold_ended(tx, agent, now, schedule)?;
    if refresh_cut {
        let fingerprint = super::fingerprint(tx, agent)?;
        if let Some(mut checkpoint) = super::cut(tx, cut)?.filter(|checkpoint| {
            checkpoint.agent.as_deref() == Some(agent)
                && checkpoint.fingerprint.as_ref() != Some(&fingerprint)
        }) {
            checkpoint.fingerprint = Some(fingerprint);
            super::save_cut(tx, &checkpoint, now)?;
        }
    }
    residence_epoch::record(tx, agent, epoch)?;
    Ok(Applied::HoldEnded)
}

fn pause(tx: &Transaction, agent: &str, now: i64) -> Result<()> {
    let copies = tx.prepare_cached(
        "SELECT f.flow_id FROM agent_move_flow_agents a JOIN flows f USING(flow_id)
         LEFT JOIN template_instances t USING(flow_id)
         WHERE a.agent_id=?1 AND f.removed=0 AND (t.expires_at IS NULL OR t.expires_at>?2)
         UNION SELECT c.flow_id FROM catalog_copies c LEFT JOIN flows f USING(flow_id)
         WHERE c.agent_id=?1 AND c.intent='on' AND c.removed_by IS NULL
           AND (f.flow_id IS NULL OR (f.removed=1 AND f.removed_by IS NULL AND f.approved_version IS NULL))
         ORDER BY flow_id",
    )?.query_map(params![agent, now], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    crate::run_cutover::pause_replacement_schedules(tx, &copies, now)?;
    for id in copies {
        crate::replacement::mark_returned(tx, &id, now)?;
        crate::decisions::withdraw_reenable_for_replacement(tx, &id, now)?;
    }
    tx.execute(
        &format!(
            "UPDATE event_receipts SET state='refused' WHERE flow_id IN ({}) AND state='backlog'",
            super::LIVE_FLOWS,
        ),
        [agent],
    )?;
    Ok(())
}

#[cfg(test)]
mod tests;
