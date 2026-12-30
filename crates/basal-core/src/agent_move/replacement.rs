use std::collections::BTreeSet;

use rusqlite::{Connection, OptionalExtension, Transaction};
use serde_json::{Map, Value, json};

use crate::replacement::STAGED_PREFIX;
use crate::replacement_stop::{self, Stop};
use crate::{CoreError, Result};

const DISABLE_FIELDS: [&str; 3] = ["disabled_by", "disabled_reason", "disabled_at"];

fn disable_fields(flow: &Map<String, Value>) -> [Value; 3] {
    DISABLE_FIELDS.map(|key| flow.get(key).cloned().unwrap_or(Value::Null))
}

pub(super) fn person_stop(flow: &Map<String, Value>) -> Option<[Value; 3]> {
    (flow.get("state").and_then(Value::as_str) == Some("disabled")
        && flow
            .get("disabled_by")
            .and_then(Value::as_str)
            .is_some_and(|actor| {
                actor.starts_with(crate::install::OPERATOR_ACTOR_PREFIX)
                    && !matches!(
                        actor,
                        "operator:restore"
                            | replacement_stop::ACTOR
                            | replacement_stop::RETURN_ACTOR
                    )
            }))
    .then(|| disable_fields(flow))
}

pub(super) fn exported_disable(
    stop: Stop,
    person: Option<[Value; 3]>,
) -> impl Iterator<Item = (String, Value)> {
    DISABLE_FIELDS
        .map(str::to_owned)
        .into_iter()
        .zip(person.unwrap_or_else(|| {
            [
                json!("operator:operator"),
                json!("paused"),
                json!(stop.at_ms),
            ]
        }))
}

pub(super) fn decode_restore(id: &str, restore: &str) -> Result<Map<String, Value>> {
    serde_json::from_str(restore)
        .map_err(|e| CoreError::Corrupt(format!("move restore of {id}: {e}")))
}

pub(super) fn catalog_flow(
    conn: &Connection,
    id: &str,
    flow: Option<&Map<String, Value>>,
) -> Result<Value> {
    let stop = replacement_stop::read(conn, id)?;
    let created_at = match (flow, stop) {
        (Some(flow), _) => flow["created_at"].clone(),
        // A stopped intent needs to carry the pause even if first use hasn't
        // created its flow here. The stream already accepts a flow object.
        (None, Some(stop)) => json!(stop.at_ms),
        (None, None) => return Ok(Value::Null),
    };
    let mut exported = Map::new();
    exported.insert("created_at".into(), created_at);
    if let Some(stop) = stop {
        let mut person = flow.and_then(person_stop);
        if person.is_none() && flow.is_some() {
            let saved: Option<String> = conn
                .query_row(
                    "SELECT restore FROM agent_move_pending WHERE flow_id=?1",
                    [id],
                    |row| row.get(0),
                )
                .optional()?;
            if let Some(saved) = saved {
                person = person_stop(&decode_restore(id, &saved)?);
            }
        }
        exported.extend(exported_disable(stop, person));
    } else {
        let fields = flow
            .filter(|flow| {
                flow["disabled_by"]
                    .as_str()
                    .is_some_and(super::stream::carries_disable)
            })
            .map_or([Value::Null, Value::Null, Value::Null], disable_fields);
        exported.extend(DISABLE_FIELDS.map(str::to_owned).into_iter().zip(fields));
    }
    Ok(Value::Object(exported))
}

/// Consume the marker left for a cut whose import committed before the pause.
/// A refused activation rolls this deletion back with the rest of the write.
pub(super) fn take_arrival(tx: &Transaction, cut_id: &str) -> Result<bool> {
    Ok(tx.execute(
        "DELETE FROM meta WHERE key=?1",
        [format!("{STAGED_PREFIX}{cut_id}")],
    )? != 0)
}

/// Staged streams have no live runs, planned fires or backlogged events, but
/// receipts and decision cards can remain from the copy this arrival replaces.
pub(super) fn stop_arriving_copy(tx: &Transaction, id: &str, now_ms: i64) -> Result<()> {
    crate::replacement::mark_copy(tx, id, now_ms)?;
    tx.execute(
        "UPDATE event_receipts SET state='refused' WHERE flow_id=?1 AND state='backlog'",
        [id],
    )?;
    crate::decisions::close_stale_reenable(tx, id, now_ms)
}

/// Activation retires live Catalog intents even if they have no flows row.
/// Also forget the stop of an ended intent if the cut replaces that copy.
pub(super) fn clear_replaced_intents(
    tx: &Transaction,
    agent: &str,
    incoming: &BTreeSet<String>,
    replacement_recorded: bool,
) -> Result<()> {
    let mut stmt = tx.prepare(
        "SELECT c.flow_id, c.removed_by IS NULL FROM catalog_copies c
         WHERE c.agent_id=?1 AND NOT EXISTS (SELECT 1 FROM flows f WHERE f.flow_id=c.flow_id)",
    )?;
    let mut rows = stmt.query([agent])?;
    while let Some(row) = rows.next()? {
        let id: String = row.get(0)?;
        if row.get::<_, bool>(1)? || incoming.contains(&id) {
            if replacement_recorded {
                replacement_stop::clear_returned(tx, &id)?;
            } else {
                replacement_stop::clear(tx, &id)?;
            }
        }
    }
    Ok(())
}
