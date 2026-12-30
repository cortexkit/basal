//! Evidence of the stops that a release overwrote, not evidence of approval.

use std::collections::BTreeMap;

use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize};

use crate::{CoreError, Result};

use super::super::{AGENT_FLOWS, Hold, LIVE_FLOWS, MOVED_PREFIX};

#[derive(Serialize, Deserialize)]
struct Receipt {
    cut_id: String,
    flows: BTreeMap<String, Previous>,
}

#[derive(Serialize, Deserialize)]
struct Previous {
    state: String,
    actor: Option<String>,
    reason: Option<String>,
    at: Option<i64>,
    tombstone: Option<Tombstone>,
}

#[derive(Clone, Serialize, Deserialize)]
struct Tombstone {
    by: String,
    at: i64,
}

fn key(agent: &str) -> String {
    format!("residence.departure:{agent}")
}

fn read(conn: &Connection, agent: &str) -> Result<Option<Receipt>> {
    let value: Option<String> = conn
        .query_row("SELECT value FROM meta WHERE key=?1", [key(agent)], |row| {
            row.get(0)
        })
        .optional()?;
    value
        .map(|value| {
            serde_json::from_str(&value)
                .map_err(|error| CoreError::Corrupt(format!("invalid departure receipt: {error}")))
        })
        .transpose()
}

fn write(tx: &Transaction, agent: &str, receipt: &Receipt) -> Result<()> {
    let value =
        serde_json::to_string(receipt).map_err(|error| CoreError::Invalid(error.to_string()))?;
    tx.execute(
        "INSERT INTO meta(key,value) VALUES (?1,?2) ON CONFLICT(key) DO UPDATE SET value=excluded.value
         WHERE meta.value IS NOT excluded.value",
        params![key(agent), value],
    )?;
    Ok(())
}

pub(in crate::agent_move) fn clear(tx: &Transaction, agent: &str) -> Result<()> {
    tx.execute("DELETE FROM meta WHERE key=?1", [key(agent)])?;
    Ok(())
}

fn belongs_to_receipt(
    conn: &Connection,
    agent: &str,
    flow: &str,
    prior: &Previous,
) -> Result<bool> {
    let Some(tombstone) = &prior.tombstone else {
        return Ok(false);
    };
    Ok(conn.query_row(
        &format!(
            "SELECT EXISTS(SELECT 1 FROM flows WHERE flow_id IN ({AGENT_FLOWS})
          AND flow_id=?2 AND removed=1 AND removed_by=?3 AND removed_at=?4
          AND agent_retirement IS NULL AND disabled_reason IS NOT 'agent_retired')"
        ),
        params![agent, flow, tombstone.by, tombstone.at],
        |row| row.get(0),
    )?)
}

fn retained(conn: &Connection, agent: &str, prior: Option<&Hold>) -> Result<Option<Receipt>> {
    let Some(Hold::Moved { cut_id, .. }) = prior else {
        return Ok(None);
    };
    let Some(mut receipt) = read(conn, agent)?.filter(|receipt| &receipt.cut_id == cut_id) else {
        return Ok(None);
    };
    let mut flows = BTreeMap::new();
    for (flow, prior) in receipt.flows {
        if belongs_to_receipt(conn, agent, &flow, &prior)? {
            flows.insert(flow, prior);
        }
    }
    receipt.flows = flows;
    Ok(Some(receipt))
}

pub(in crate::agent_move) fn release(
    tx: &Transaction,
    agent: &str,
    cut_id: &str,
    prior: Option<&Hold>,
    holder: &str,
    now: i64,
) -> Result<()> {
    record(
        tx,
        agent,
        cut_id,
        prior,
        Some(Tombstone {
            by: format!("{MOVED_PREFIX}{holder}"),
            at: now,
        }),
    )
}

pub(in crate::agent_move) fn archive(
    tx: &Transaction,
    agent: &str,
    cut_id: &str,
    prior: Option<&Hold>,
) -> Result<()> {
    if matches!(prior, Some(Hold::Moved { .. })) {
        record(tx, agent, cut_id, prior, None)?;
    }
    Ok(())
}

fn record(
    tx: &Transaction,
    agent: &str,
    cut_id: &str,
    prior: Option<&Hold>,
    tombstone: Option<Tombstone>,
) -> Result<()> {
    let mut receipt = retained(tx, agent, prior)?.unwrap_or_else(|| Receipt {
        cut_id: cut_id.into(),
        flows: BTreeMap::new(),
    });
    let mut statement = tx.prepare(&format!(
        "SELECT flow_id,state,disabled_by,disabled_reason,disabled_at FROM flows
         WHERE flow_id IN ({LIVE_FLOWS}) AND removed=0"
    ))?;
    let mut rows = statement.query([agent])?;
    while let Some(row) = rows.next()? {
        receipt.flows.insert(
            row.get(0)?,
            Previous {
                state: row.get(1)?,
                actor: row.get(2)?,
                reason: row.get(3)?,
                at: row.get(4)?,
                tombstone: tombstone.clone(),
            },
        );
    }
    receipt.cut_id = cut_id.to_owned();
    write(tx, agent, &receipt)
}

pub(super) fn restore(tx: &Transaction, agent: &str, cut_id: &str, now: i64) -> Result<()> {
    let Some(receipt) = read(tx, agent)?.filter(|receipt| receipt.cut_id == cut_id) else {
        return Ok(());
    };
    for (flow, previous) in receipt.flows {
        if !belongs_to_receipt(tx, agent, &flow, &previous)?
            || crate::templates::expired(tx, &flow, now)?
            || !crate::standing::approved_under_move_tombstone(tx, &flow)?
        {
            continue;
        }
        tx.execute(
            "UPDATE flows SET removed=0,removed_by=NULL,removed_at=NULL,
             state=?2,disabled_by=?3,disabled_reason=?4,disabled_at=?5 WHERE flow_id=?1",
            params![
                flow,
                previous.state,
                previous.actor,
                previous.reason,
                previous.at
            ],
        )?;
    }
    Ok(())
}
