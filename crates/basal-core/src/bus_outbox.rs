//! Bus delivery state is independent of the fallback call on the same row.
use crate::owner_cards;
use crate::{CoreError, Result, Runtime};
use cortexkit_role_tool_provider::{
    LateResultReady, late_result_ready_msg_id, late_result_ready_reader,
};
use rusqlite::{OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::time::Duration;

pub const LATE_RESULT_READY: &str = "codemode.late_result_ready";
pub const FLOW_COPY_CHANGED: &str = "flow_copy_changed";
const COPY_CHANGED_KIND: &str = "flow_copy_changed.v1";

pub(crate) enum CopyState<'a> {
    Pending(&'a str),
    Ensured(u32),
    Declined(&'a str),
    NotInstalled,
}

pub(crate) fn enqueue_copy_changed(
    tx: &Transaction<'_>,
    flow: &str,
    state: CopyState<'_>,
    now: i64,
) -> Result<()> {
    let turns_off = matches!(state, CopyState::NotInstalled);
    let mut body = match state {
        CopyState::Pending(id) => json!({"state":"pending","card_id":id}),
        CopyState::Ensured(version) => json!({"state":"ensured","version":version}),
        CopyState::Declined(id) => json!({"state":"declined","card_id":id}),
        CopyState::NotInstalled => json!({"state":"not_installed"}),
    };
    // Keep the sequence and the last announced state with the copy. Published
    // outbox rows can be pruned without losing either. An imported copy may
    // have an announced sequence from its source but no local event state.
    // The time of day is the floor of the sequence, because Agent Coordination
    // drops lower numbers, also after an older copy of this store was put back.
    let changed = tx
        .query_row(
            "UPDATE catalog_copies SET event_seq=MAX(event_seq+1,?4),event_state=?2
         WHERE flow_id=?1 AND event_state IS NOT ?2 AND (NOT ?3 OR event_state IS NOT NULL OR event_seq>0)
         RETURNING package,agent_id,event_seq",
            params![flow, body.to_string(), turns_off, now],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, i64>(2)?,
                ))
            },
        )
        .optional()?;
    if let Some((package, agent, seq)) = changed {
        body["flow_id"] = json!(flow);
        body["package"] = json!(package);
        body["agent_id"] = json!(agent);
        body["seq"] = json!(seq);
        tx.execute(
            "INSERT INTO outbox(at,kind,flow_id,body,bus_retry_at) VALUES (?1,?2,?3,?4,?1)",
            params![now, COPY_CHANGED_KIND, flow, body.to_string()],
        )?;
    }
    Ok(())
}

#[derive(Serialize, Deserialize)]
struct LateResultWake {
    #[serde(flatten)]
    ready: LateResultReady,
    event_id: String,
}

pub struct BusEvent {
    pub seq: i64,
    pub name: &'static str,
    pub reader: Option<String>,
    pub message_id: String,
    pub body: String,
}

/// Called only for a newly inserted feed row, inside that row's transaction.
pub fn enqueue_late_result_wake(
    tx: &Transaction<'_>,
    custodian: &str,
    call_key: &str,
    outcome: &str,
    event_id: &str,
    now: i64,
) -> Result<()> {
    let Some(module) = late_result_ready_reader(custodian) else {
        // Direct callers have no module reader and continue pulling the feed.
        return Ok(());
    };
    let wake = LateResultWake {
        ready: LateResultReady::new(call_key, outcome),
        event_id: event_id.to_owned(),
    };
    wake.ready
        .validate()
        .map_err(|e| CoreError::Invalid(e.to_string()))?;
    tx.execute("INSERT INTO outbox(at,kind,flow_id,recipient,body,bus_retry_at) VALUES (?1,?2,'',?3,?4,?1)",
        params![now, LATE_RESULT_READY, module, serde_json::to_string(&wake).map_err(|e| CoreError::Invalid(e.to_string()))?])?;
    Ok(())
}

/// The kinds of outbox rows that go out over the bus only, as an SQL list. Such a
/// row is done when `bus_published_at` is set, and never gets `delivered_at`.
/// The list matches the partial index of pending bus events, so that a query
/// doesn't scan the kept history. The index lacks the messages of `owner_cards`,
/// so those are asked for apart, and they get both marks.
pub const BUS_KINDS: &str =
    "('flow.owner_notice','codemode.late_result_ready','attribution.fact','flow_copy_changed.v1')";
const ORDERED_KINDS: &str = "('flow.owner_notice','flow_copy_changed.v1')";
// Select by the restored sequence boundary before looking at payloads or retry
// times. No ordered flow head or other outbox participates in this queue.
const HELD_PENDING: &str =
    "seq > ?1 AND kind = 'codemode.late_result_ready' AND bus_published_at IS NULL";

// For each ordered kind, a flow's oldest unpublished event blocks later ones
// even in backoff. Use the same filter for the wake timer so a blocked sibling
// does not keep waking the publisher before the head's retry is due.
fn publishable() -> String {
    let residence_held = crate::agent_move::held(
        "outbox.flow_id",
        &crate::agent_move::residence::hold_sql("hold"),
    );
    format!(
        "bus_published_at IS NULL AND kind IN {BUS_KINDS} \
         AND (kind<>'flow.owner_notice' OR NOT {residence_held}) \
         AND (kind NOT IN {ORDERED_KINDS} OR seq IN (\
             SELECT MIN(seq) FROM outbox WHERE bus_published_at IS NULL \
             AND kind IN {BUS_KINDS} AND kind IN {ORDERED_KINDS} GROUP BY kind,flow_id))"
    )
}

/// The longest wait before an event is sent to the bus again.
pub(crate) const RETRY_MAX: Duration = Duration::from_secs(30);

impl Runtime {
    /// Earliest durable bus retry, including lifecycle events. No pending rows
    /// means the publisher can remain asleep until an outbox commit signals it.
    pub fn next_bus_event_at(&self) -> Result<Option<i64>> {
        let now = self.config().clock.now_ms();
        let next: Option<i64> = match self.store().restore_hold() {
            crate::RestoreHold::Held(summary) => self.store().read(|c| {
                let floor = crate::store::sqlite_integer(summary.old_rows_through.outbox)?;
                Ok(c.prepare_cached(&format!(
                    "SELECT MIN(bus_retry_at) FROM outbox WHERE {HELD_PENDING}"
                ))?
                .query_row([floor], |r| r.get(0))?)
            })?,
            crate::RestoreHold::Invalid(_) => return Ok(None),
            crate::RestoreHold::Absent => self.store().read(|c| {
                let (eligible, cards) = (publishable(), owner_cards::sendable());
                let mut stmt = c.prepare_cached(&format!(
                    "SELECT MIN(at) FROM (SELECT MIN(bus_retry_at) AS at FROM outbox WHERE {eligible} \
                     UNION ALL SELECT MIN(bus_retry_at) AS at FROM outbox WHERE {cards} \
                     UNION ALL SELECT MIN(retry_at) AS at FROM template_event_outbox WHERE published_at IS NULL
                     UNION ALL SELECT (SELECT retry_at FROM flow_version_event_outbox
                         WHERE published_at IS NULL ORDER BY position LIMIT 1))"
                ))?;
                Ok(stmt.query_row([], |r| r.get(0))?)
            })?,
        };
        Ok(next.map(|at| {
            if crate::clock::timer_due(at, now, RETRY_MAX) {
                at.min(now)
            } else {
                at
            }
        }))
    }

    pub fn pending_bus_events(&self, limit: usize) -> Result<Vec<BusEvent>> {
        let now = self.config().clock.now_ms();
        let limit = crate::store::sqlite_integer(limit)?;
        let before_put_back = crate::clock::set_before_put_back(now, RETRY_MAX);
        let hold = self.store().restore_hold();
        let rows = self.store().read(|c| {
            let row = |r: &rusqlite::Row<'_>| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, Option<String>>(2)?,
                    r.get::<_, String>(3)?,
                ))
            };
            Ok(match hold {
                crate::RestoreHold::Absent => {
                    let (eligible, cards) = (publishable(), owner_cards::sendable());
                    let mut stmt = c.prepare_cached(&format!(
                        "SELECT seq,kind,recipient,body,bus_retry_at FROM outbox WHERE {eligible} \
                         AND (bus_retry_at<=?1 OR bus_retry_at>?3) \
                         UNION ALL SELECT seq,kind,recipient,body,bus_retry_at FROM outbox WHERE {cards} \
                         AND (bus_retry_at<=?1 OR bus_retry_at>?3) \
                         ORDER BY bus_retry_at,seq LIMIT ?2"
                    ))?;
                    stmt.query_map(params![now, limit, before_put_back], row)?
                        .collect::<rusqlite::Result<Vec<_>>>()?
                }
                crate::RestoreHold::Held(summary) => {
                    let floor = crate::store::sqlite_integer(summary.old_rows_through.outbox)?;
                    let mut stmt = c.prepare_cached(&format!(
                        "SELECT seq,kind,recipient,body FROM outbox WHERE {HELD_PENDING} \
                         AND (bus_retry_at<=?2 OR bus_retry_at>?3) ORDER BY bus_retry_at,seq LIMIT ?4"
                    ))?;
                    stmt.query_map(params![floor, now, before_put_back, limit], row)?
                        .collect::<rusqlite::Result<Vec<_>>>()?
                }
                crate::RestoreHold::Invalid(_) => Vec::new(),
            })
        })?;
        rows.into_iter().filter_map(|(seq,kind,reader,body)| {
            // Old builds stored only a feed sequence. A wake is only a hint:
            // readers reconcile on startup, so retire it instead of retrying an
            // obsolete payload or guessing the feed entry's event id.
            if kind == LATE_RESULT_READY
                && serde_json::from_str::<Value>(&body).ok().is_some_and(|value| {
                    value.as_object().is_some_and(|fields| fields.len() == 1)
                        && value["seq"].as_i64().is_some_and(|seq| seq > 0)
                })
            {
                return match self.finish_bus_row(seq) {
                    Ok(changed) => {
                        if changed {
                            tracing::info!(target: "events", seq, "retired legacy late-result wake without publishing; readers reconcile their feeds");
                        }
                        None
                    }
                    Err(error) => Some(Err(error)),
                };
            }
            let event = (|| {
                let value: Value = serde_json::from_str(&body).map_err(|e| CoreError::Corrupt(e.to_string()))?;
                let (name, reader, message_id, body) = if kind == LATE_RESULT_READY {
                    let target = reader.ok_or_else(|| CoreError::Corrupt("wake lacks recipient".into()))?;
                    let wake: LateResultWake = serde_json::from_str(&body).map_err(|e| CoreError::Corrupt(e.to_string()))?;
                    wake.ready.validate().map_err(|e| CoreError::Corrupt(e.to_string()))?;
                    if wake.event_id.is_empty() {
                        return Err(CoreError::Corrupt("wake lacks event id".into()));
                    }
                    let message_id = late_result_ready_msg_id(&wake.event_id, &target);
                    let payload = serde_json::to_string(&wake.ready).map_err(|e| CoreError::Corrupt(e.to_string()))?;
                    ("late_result_ready", Some(target), message_id, payload)
                } else if kind == "attribution.fact" {
                    ("attribution_fact", None, value["fact_id"].as_str().ok_or_else(|| CoreError::Corrupt("attribution fact lacks id".into()))?.to_owned(), body)
                } else if kind == COPY_CHANGED_KIND {
                    // JetStream drops an id it has just seen. The store's id
                    // keeps two computers apart, and the copy's own number goes
                    // on rising after an older store was put back, unlike the
                    // number of the outbox row.
                    let (Some(flow), Some(order)) = (value["flow_id"].as_str(), value["seq"].as_i64()) else {
                        return Err(CoreError::Corrupt("copy change lacks its flow or number".into()));
                    };
                    let id = format!("{}:{COPY_CHANGED_KIND}:{flow}:{order}", self.store().store_id());
                    (FLOW_COPY_CHANGED, None, id, body)
                } else if kind == owner_cards::KIND {
                    (owner_cards::OWNER_CARDS, None, value["notice_id"].as_str().ok_or_else(|| CoreError::Corrupt("owner cards message lacks id".into()))?.to_owned(), body)
                } else {
                    ("flow_owner_notice", None, value["notice_id"].as_str().ok_or_else(|| CoreError::Corrupt("owner notice lacks id".into()))?.to_owned(), body)
                };
                Ok(BusEvent { seq, name, reader, message_id, body })
            })();
            if event.is_err() {
                match self.retry_bus_row(seq) {
                    Ok(true) => tracing::warn!(target: "events", seq, "malformed bus outbox row; retaining it with durable backoff"),
                    Ok(false) => {}
                    Err(error) => return Some(Err(error)),
                }
            }
            Some(event)
        }).collect()
    }

    pub fn bus_event_published(&self, event: &BusEvent) -> Result<()> {
        self.finish_bus_row(event.seq).map(|_| ())
    }

    /// A build that doesn't know the messages of `owner_cards` judges their rows
    /// by `delivered_at`, both when it deletes old rows and when it reports what
    /// is stuck. So they get that mark as well, and this build judges them alike.
    fn finish_bus_row(&self, seq: i64) -> Result<bool> {
        self.store().write(|tx| {
            let changed = tx.execute(
                "UPDATE outbox SET bus_published_at=?2,
                     delivered_at=CASE WHEN kind=?3 THEN ?2 ELSE delivered_at END
                 WHERE seq=?1 AND bus_published_at IS NULL",
                params![seq, self.config().clock.now_ms(), owner_cards::KIND],
            )?;
            Ok(changed != 0)
        })
    }

    pub fn bus_event_retry(&self, event: &BusEvent) -> Result<()> {
        self.retry_bus_row(event.seq).map(|_| ())
    }

    fn retry_bus_row(&self, seq: i64) -> Result<bool> {
        self.store().write(|tx| {
            let attempts: u32 = tx.query_row("SELECT bus_attempts FROM outbox WHERE seq=?1", [seq], |r|r.get(0))?;
            let delay = (250i64 * (1i64 << attempts.min(7))).min(30_000);
            tx.execute("UPDATE outbox SET bus_attempts=bus_attempts+1,bus_retry_at=?2 WHERE seq=?1 AND bus_published_at IS NULL", params![seq,self.config().clock.now_ms().saturating_add(delay)])?;
            Ok(attempts == 0)
        })
    }
}
