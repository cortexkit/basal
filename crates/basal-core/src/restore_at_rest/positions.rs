use rusqlite::{Connection, Transaction, params};

use super::{OldRowsThrough, Summary};
use crate::{CoreError, Result, store::read_unsigned};

const OUTBOX: &str = "outbox";
const LATE_RESULTS: &str = "codemode_late_results";

pub(super) fn reserve(
    tx: &Transaction<'_>,
    earlier: Option<&OldRowsThrough>,
) -> Result<OldRowsThrough> {
    let outbox = high_water(tx, OUTBOX)?;
    let late_results = high_water(tx, LATE_RESULTS)?;
    let mut floors = copied_positions(tx)?;
    floors.outbox = floors.outbox.max(outbox);
    floors.codemode_late_results = floors.codemode_late_results.max(late_results);
    if let Some(earlier) = earlier {
        floors.outbox = floors.outbox.max(earlier.outbox);
        floors.codemode_late_results = floors
            .codemode_late_results
            .max(earlier.codemode_late_results);
        floors.flow_version_event_outbox = floors
            .flow_version_event_outbox
            .max(earlier.flow_version_event_outbox);
        for (flow_id, &prior) in &earlier.template_event_outbox {
            let floor = floors
                .template_event_outbox
                .entry(flow_id.clone())
                .or_default();
            *floor = (*floor).max(prior);
        }
    }
    reserve_floor(tx, OUTBOX, outbox, floors.outbox)?;
    reserve_floor(tx, LATE_RESULTS, late_results, floors.codemode_late_results)?;
    Ok(floors)
}

pub(super) fn check_copied(conn: &Connection, summary: &Summary) -> Result<()> {
    let floors = &summary.old_rows_through;
    let copied = copied_positions(conn)?;
    super::queues::check_before_first_start(conn, summary)?;
    for (queue, position, floor) in [
        (
            LATE_RESULTS,
            copied.codemode_late_results,
            floors.codemode_late_results,
        ),
        (
            "flow_version_event_outbox",
            copied.flow_version_event_outbox,
            floors.flow_version_event_outbox,
        ),
    ] {
        if position > floor {
            return Err(CoreError::Corrupt(format!(
                "{queue}: copied position above restore floor"
            )));
        }
    }
    for (id, position) in copied.template_event_outbox {
        if floors
            .template_event_outbox
            .get(&id)
            .is_none_or(|floor| position > *floor)
        {
            return Err(CoreError::Corrupt(format!(
                "template_event_outbox: copied position above restore floor for {id}"
            )));
        }
    }
    Ok(())
}

fn copied_positions(conn: &Connection) -> Result<OldRowsThrough> {
    Ok(OldRowsThrough {
        outbox: max_position(conn, "SELECT max(seq) FROM outbox")?,
        codemode_late_results: max_position(conn, "SELECT max(seq) FROM codemode_late_results")?
            .max(max_position(
                conn,
                "SELECT max(through_seq) FROM codemode_late_acks",
            )?),
        flow_version_event_outbox: max_position(
            conn,
            "SELECT max(position) FROM flow_version_event_outbox",
        )?,
        template_event_outbox: conn
            .prepare("SELECT flow_id,max(seq) FROM template_event_outbox GROUP BY flow_id")?
            .query_map([], |r| Ok((r.get(0)?, read_unsigned(r, 1)?)))?
            .collect::<rusqlite::Result<_>>()?,
    })
}

pub(super) fn check(conn: &Connection, floors: &OldRowsThrough) -> Result<()> {
    check_floor(conn, OUTBOX, floors.outbox)?;
    check_late_floor(conn, floors.codemode_late_results)?;
    sqlite_position(
        "flow_version_event_outbox",
        floors.flow_version_event_outbox,
    )?;
    for &floor in floors.template_event_outbox.values() {
        sqlite_position("template_event_outbox", floor)?;
    }
    Ok(())
}

pub(super) fn check_late_floor(conn: &Connection, floor: u64) -> Result<()> {
    check_floor(conn, LATE_RESULTS, floor)
}

fn max_position(conn: &Connection, sql: &str) -> Result<u64> {
    let max: Option<i64> = conn.query_row(sql, [], |row| row.get(0))?;
    u64::try_from(max.unwrap_or(0))
        .map_err(|_| CoreError::Corrupt(format!("negative restore position: {sql}")))
}

fn high_water(conn: &Connection, queue: &str) -> Result<u64> {
    let mut statement = conn.prepare("SELECT seq FROM sqlite_sequence WHERE name=?1")?;
    let mut rows = statement.query([queue])?;
    let Some(row) = rows.next()? else {
        return Ok(0);
    };
    let seq = read_unsigned(row, 0)?;
    if rows.next()?.is_some() {
        return Err(CoreError::Corrupt(format!(
            "{queue}: duplicate allocator entries"
        )));
    }
    Ok(seq)
}

fn sqlite_position(queue: &str, position: u64) -> Result<i64> {
    i64::try_from(position).map_err(|_| {
        CoreError::Corrupt(format!(
            "{queue}: restore position exceeds SQLite integer range"
        ))
    })
}

fn with_room_above(queue: &str, position: u64) -> Result<i64> {
    let position = sqlite_position(queue, position)?;
    if position == i64::MAX {
        return Err(CoreError::Corrupt(format!(
            "{queue}: no higher position left"
        )));
    }
    Ok(position)
}

fn check_floor(conn: &Connection, queue: &str, floor: u64) -> Result<()> {
    let floor = with_room_above(queue, floor)?;
    if with_room_above(queue, high_water(conn, queue)?)? < floor {
        return Err(CoreError::Corrupt(format!(
            "{queue}: allocator below restore floor"
        )));
    }
    Ok(())
}

fn reserve_floor(tx: &Transaction<'_>, queue: &str, high_water: u64, floor: u64) -> Result<()> {
    let position = with_room_above(queue, floor)?;
    // SQLite adds the allocator row on the first insert. A saved cursor can
    // reserve positions even when that row does not exist in the copy.
    if high_water < floor
        && tx.execute(
            "UPDATE sqlite_sequence SET seq=?2 WHERE name=?1",
            params![queue, position],
        )? == 0
    {
        tx.execute(
            "INSERT INTO sqlite_sequence(name,seq) VALUES (?1,?2)",
            params![queue, position],
        )?;
    }
    Ok(())
}
