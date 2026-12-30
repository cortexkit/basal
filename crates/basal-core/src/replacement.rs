//! Apply a registration decision before any startup recovery can start work.

use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde::{
    Deserialize, Deserializer, Serialize,
    de::{DeserializeOwned, MapAccess, Visitor, value::MapAccessDeserializer},
};

use crate::{
    CoreError, RestoreHold, Result, Store,
    replacement_decision::ReplacementDecision,
    restore_at_rest::{binding::Evidence, load_binding},
};

pub(crate) const RECEIPT_KEY: &str = "replacement.receipt";
pub(crate) const VETO_KEY: &str = "replacement.veto";
pub(crate) const STAGED_PREFIX: &str = "replacement_arrival:";

#[derive(Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    // Kept sorted so lookup is by computer, never by wall-clock time.
    #[serde(deserialize_with = "read_decisions")]
    decisions: Vec<ReplacementDecision>,
}

fn read_decisions<'de, D: Deserializer<'de>>(
    de: D,
) -> std::result::Result<Vec<ReplacementDecision>, D::Error> {
    #[derive(Deserialize)]
    struct Entry(#[serde(deserialize_with = "read_decision_object")] ReplacementDecision);

    Vec::<Entry>::deserialize(de).map(|entries| entries.into_iter().map(|entry| entry.0).collect())
}

fn read_decision_object<'de, D: Deserializer<'de>>(
    de: D,
) -> std::result::Result<ReplacementDecision, D::Error> {
    struct DecisionObject;

    impl<'de> Visitor<'de> for DecisionObject {
        type Value = ReplacementDecision;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a replacement decision object")
        }

        fn visit_map<M: MapAccess<'de>>(
            self,
            map: M,
        ) -> std::result::Result<Self::Value, M::Error> {
            ReplacementDecision::deserialize(MapAccessDeserializer::new(map))
        }
    }

    de.deserialize_map(DecisionObject)
}

impl Receipt {
    fn read(conn: &Connection) -> Result<Self> {
        let receipt: Self = read_record(conn, RECEIPT_KEY)?.unwrap_or_default();
        if receipt
            .decisions
            .windows(2)
            .any(|pair| pair[0].machine_id() >= pair[1].machine_id())
        {
            return Err(CoreError::Corrupt(format!(
                "{RECEIPT_KEY}: expected one decision per computer in order"
            )));
        }
        Ok(receipt)
    }

    fn observe(&mut self, decision: &ReplacementDecision) -> bool {
        match self
            .decisions
            .binary_search_by(|old| old.machine_id().cmp(decision.machine_id()))
        {
            Ok(index) if decision.needs_pause(Some(&self.decisions[index])) => {
                self.decisions[index] = decision.clone();
            }
            Ok(_) => return false,
            Err(index) => self.decisions.insert(index, decision.clone()),
        }
        true
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Veto {
    run_id: String,
}

impl Veto {
    fn check_run(&self, run_id: &str) -> Result<()> {
        if self.run_id.is_empty() || self.run_id != run_id {
            return Err(CoreError::Corrupt(format!(
                "{VETO_KEY}: veto does not match the restore run"
            )));
        }
        Ok(())
    }
}

fn read_record<T: DeserializeOwned>(conn: &Connection, key: &str) -> Result<Option<T>> {
    let value: Option<String> = conn
        .query_row("SELECT value FROM meta WHERE key=?1", [key], |r| r.get(0))
        .optional()?;
    value
        .map(|text| {
            if !text.trim_start().starts_with('{') {
                return Err(CoreError::Corrupt(format!("{key}: expected a JSON object")));
            }
            serde_json::from_str(&text)
                .map_err(|_| CoreError::Corrupt(format!("{key}: malformed record")))
        })
        .transpose()
}

fn save_record(tx: &Transaction<'_>, key: &str, value: &impl Serialize) -> Result<()> {
    let text =
        serde_json::to_string(value).map_err(|error| CoreError::Invalid(error.to_string()))?;
    tx.execute(
        "INSERT INTO meta(key,value) VALUES (?1,?2) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        params![key, text],
    )?;
    Ok(())
}

struct Pending {
    veto: Option<Veto>,
    receipt: Option<Receipt>,
}

fn pending(
    conn: &Connection,
    held_run: Option<&str>,
    decision: Option<&ReplacementDecision>,
) -> Result<Pending> {
    let veto: Option<Veto> = read_record(conn, VETO_KEY)?;
    if let Some(veto) = &veto {
        if let Some(run_id) = held_run {
            veto.check_run(run_id)?;
        } else if !matches!(load_binding(conn)?, Evidence::Released(record)
            if !veto.run_id.is_empty() && record.run_id() == veto.run_id)
        {
            return Err(CoreError::Corrupt(format!(
                "{VETO_KEY}: veto has no matching local release"
            )));
        }
    }
    let mut receipt = None;
    if let Some(decision) = decision {
        let mut current = Receipt::read(conn)?;
        // A receipt in a restored backup does not prove that this restore was paused here.
        if current.observe(decision) || (held_run.is_some() && veto.is_none()) {
            receipt = Some(current);
        }
    }
    Ok(Pending { veto, receipt })
}

impl Pending {
    fn needs_write(&self, held_run: Option<&str>) -> bool {
        self.receipt.is_some() || (held_run.is_none() && self.veto.is_some())
    }
}

impl Store {
    /// Apply the decision from this startup's registration under the exclusive
    /// store lock. Call before constructing a runtime or recovering hosts.
    pub fn apply_replacement(
        &self,
        decision: Option<&ReplacementDecision>,
        now_ms: i64,
    ) -> Result<()> {
        let hold = self.restore_hold();
        let held_run = match &hold {
            RestoreHold::Invalid(reason) => {
                return Err(CoreError::Corrupt(format!(
                    "invalid restore evidence: {reason}"
                )));
            }
            RestoreHold::Held(_) if decision.is_none() => return Ok(()),
            RestoreHold::Held(summary) => Some(summary.run_id.as_str()),
            RestoreHold::Absent => None,
        };
        if !self
            .read(|conn| pending(conn, held_run, decision))?
            .needs_write(held_run)
        {
            return Ok(());
        }
        self.write(|tx| {
            let pending = pending(tx, held_run, decision)?;
            if !pending.needs_write(held_run) {
                return Ok(());
            }
            if let Some(run_id) = held_run {
                if !matches!(load_binding(tx)?, Evidence::Held(binding) if binding.summary.run_id == run_id) {
                    return Err(CoreError::Corrupt("replacement: restore hold changed".into()));
                }
                if pending.veto.is_none() {
                    save_record(tx, VETO_KEY, &Veto { run_id: run_id.into() })?;
                }
            } else if let Some(veto) = pending.veto {
                consume_veto(tx, &veto.run_id, now_ms, pending.receipt.is_some())?;
            } else {
                if matches!(load_binding(tx)?, Evidence::Held(_)) {
                    return Err(CoreError::Corrupt("replacement: restore hold changed".into()));
                }
                pause_copies(tx, now_ms, true)?;
            }
            if let Some(receipt) = pending.receipt {
                save_record(tx, RECEIPT_KEY, &receipt)?;
            }
            Ok(())
        })
    }
}

pub(crate) fn veto_for_run(conn: &Connection, run_id: &str) -> Result<bool> {
    let Some(veto) = read_record::<Veto>(conn, VETO_KEY)? else {
        return Ok(false);
    };
    veto.check_run(run_id)?;
    Ok(true)
}

/// Apply a held replacement decision as part of the caller's release write.
/// The caller supplies the validated hold's run ID, retires copied decisions,
/// and changes the hold markers in the same store transaction.
pub fn consume_replacement_veto(tx: &Transaction<'_>, run_id: &str, now_ms: i64) -> Result<bool> {
    consume_veto(tx, run_id, now_ms, false)
}

fn consume_veto(
    tx: &Transaction<'_>,
    run_id: &str,
    now_ms: i64,
    withdraw_questions: bool,
) -> Result<bool> {
    if !veto_for_run(tx, run_id)? {
        return Ok(false);
    }
    pause_copies(tx, now_ms, withdraw_questions)?;
    tx.execute("DELETE FROM meta WHERE key=?1", [VETO_KEY])?;
    Ok(true)
}

fn pause_copies(tx: &Transaction<'_>, now_ms: i64, withdraw_questions: bool) -> Result<()> {
    // A move can leave a Catalog copy waiting for its first ensure. Its row
    // looks removed, or doesn't exist yet, but an on intent still owns a copy.
    let copies = tx
        .prepare(
            "SELECT f.flow_id FROM flows f WHERE f.removed=0
             UNION ALL
             SELECT c.flow_id FROM catalog_copies c LEFT JOIN flows f USING(flow_id)
             WHERE c.intent='on' AND c.removed_by IS NULL
               AND (f.flow_id IS NULL OR (f.removed=1 AND f.removed_by IS NULL
                                         AND f.approved_version IS NULL))
             ORDER BY flow_id",
        )?
        .query_map([], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let live_runs = crate::store::has_table(tx, "live_runs")?;
    let legacy_runs = crate::store::has_table(tx, "runs")?;
    crate::run_cutover::pause_replacement_schedules(tx, &copies, now_ms)?;
    for id in copies {
        mark_copy(tx, &id, now_ms)?;
        tx.execute(
            "UPDATE event_receipts SET state='refused' WHERE flow_id=?1 AND state='backlog'",
            [&id],
        )?;
        if withdraw_questions {
            crate::decisions::withdraw_reenable_for_replacement(tx, &id, now_ms)?;
        }
        if live_runs {
            crate::run_removal::capture(tx, &id, now_ms)?;
        }
        if legacy_runs {
            crate::run_removal::capture_legacy(tx, &id, now_ms)?;
        }
    }
    tx.execute(
        "INSERT INTO meta(key,value)
         SELECT ?1 || cut_id, ?2 FROM agent_move_cuts WHERE side='receiver' AND step='imported'
         ON CONFLICT(key) DO NOTHING",
        params![STAGED_PREFIX, now_ms],
    )?;
    Ok(())
}

/// Stop the existing copy without overwriting an independent disable. A
/// Catalog intent can carry the key even before it has a `flows` row.
pub(crate) fn mark_copy(tx: &Transaction<'_>, flow_id: &str, now_ms: i64) -> Result<()> {
    mark_local_pause(tx, flow_id, now_ms, false)
}

pub(crate) fn mark_returned(tx: &Transaction<'_>, flow_id: &str, now_ms: i64) -> Result<()> {
    mark_local_pause(tx, flow_id, now_ms, true)
}

fn mark_local_pause(
    tx: &Transaction<'_>,
    flow_id: &str,
    now_ms: i64,
    returned: bool,
) -> Result<()> {
    use crate::replacement_stop::{self, RETURN_ACTOR, Stop};

    crate::restore_at_rest::customs::displace_attempt(tx, flow_id, now_ms)?;
    let mut stop = replacement_stop::read(tx, flow_id)?.unwrap_or(Stop {
        at_ms: now_ms,
        ..Stop::default()
    });
    let known = if returned {
        std::mem::replace(&mut stop.returned_without_data, true)
    } else {
        std::mem::replace(&mut stop.replacement, true)
    };
    // An unreadable record already counts as a replacement stop. Leave it as
    // it is unless it has to say more.
    if !known {
        replacement_stop::write(tx, flow_id, stop)?;
    }
    let (actor, reason) = stop.labels();
    tx.execute(
        "UPDATE flows SET state='disabled', disabled_by=?2, disabled_reason=?3, disabled_at=?4
         WHERE flow_id=?1 AND (state='enabled' OR (?2<>?5 AND disabled_by=?5 AND state='disabled'))",
        params![flow_id, actor, reason, now_ms, RETURN_ACTOR],
    )?;
    Ok(())
}

#[cfg(test)]
#[path = "replacement_tests.rs"]
mod tests;
