//! Timing facts use the committed cutoff and the bound reminders, not the clock.

use std::collections::BTreeSet;

use rusqlite::{Row, Transaction};

use crate::{
    CoreError, Result,
    display::BOUND_PARAMS,
    schedule::{spec, table},
    templates,
};

use crate::restore_at_rest::{
    ReminderOutcome,
    binding::Binding,
    stopped,
    watermark::{EndFact, reminder_outcome},
};

use super::decode_field;

const INVALID_MANIFEST: &str = "invalid restore candidate approved schedule";
const INVALID_BINDING: &str = "invalid restore candidate schedule binding";

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct End {
    pub(crate) incarnation: i64,
    pub(crate) end_ms: Option<i64>,
}

pub(crate) struct CurrentEnd {
    pub(crate) end: End,
    pub(crate) notified: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Timing {
    NotOneShot,
    OneShot(Option<i64>),
}

pub(crate) struct Facts {
    pub(crate) unreadable: bool,
    pub(crate) bound_end: Option<End>,
    pub(crate) current_end: Option<CurrentEnd>,
    pub(crate) expired: bool,
    pub(crate) stored_schedule: Option<Timing>,
    pub(crate) approved_schedule: Option<Timing>,
    pub(crate) upcoming: bool,
}

pub(in crate::restore_at_rest::review) struct InstanceSettings {
    pub(in crate::restore_at_rest::review) params: String,
    pub(in crate::restore_at_rest::review) grant_guards: String,
}

impl Facts {
    pub(super) fn allows(&self) -> bool {
        !self.unreadable
            && !self.expired
            && self.current_end.as_ref().is_none_or(|end| !end.notified)
            && self.bound_end == self.current_end.as_ref().map(|end| end.end)
            && !self
                .stored_schedule
                .zip(self.approved_schedule)
                .is_some_and(|(stored, approved)| stored != approved)
            && match self.stored_schedule.or(self.approved_schedule) {
                Some(Timing::OneShot(_)) => self.upcoming,
                Some(Timing::NotOneShot) | None => true,
            }
    }
}

pub(super) struct ReviewTimes<'a> {
    cutoff: i64,
    ends: &'a [EndFact],
    upcoming: BTreeSet<(&'a str, i64)>,
}

impl<'a> ReviewTimes<'a> {
    pub(super) fn new(binding: &'a Binding, cutoff: i64) -> Self {
        Self {
            cutoff,
            ends: binding.watermark.end_facts(),
            upcoming: binding
                .summary
                .reminders
                .iter()
                .filter(|r| {
                    reminder_outcome(r, &binding.summary, cutoff) == ReminderOutcome::Upcoming
                })
                .map(|r| (r.flow_id.as_str(), r.due_ms))
                .collect(),
        }
    }

    pub(super) fn read(
        &self,
        tx: &Transaction<'_>,
        flow_id: &str,
        manifest: Option<&str>,
    ) -> Result<(Facts, Option<InstanceSettings>)> {
        let bound_end = self
            .ends
            .binary_search_by_key(&flow_id, |fact| fact.flow_id.as_str())
            .ok()
            .map(|index| End {
                incarnation: self.ends[index].incarnation,
                end_ms: self.ends[index].end_ms,
            });
        let expired = bound_end
            .and_then(|end| end.end_ms)
            .is_some_and(|end| end <= self.cutoff);

        let mut statement = tx.prepare_cached(&format!(
            "SELECT t.flow_id IS NOT NULL,t.incarnation,t.expires_at,t.expiry_notified,t.params,
                    t.grant_guards,{BOUND_PARAMS}
             FROM flows f LEFT JOIN template_instances t USING(flow_id)
             WHERE f.flow_id=?1"
        ))?;
        let mut query = statement.query([flow_id])?;
        let row = query
            .next()?
            .ok_or_else(|| CoreError::Corrupt("missing restore candidate flow".into()))?;
        const INVALID_END: &str = "invalid restore candidate instance end";
        // Only values decoded from this row are optional evidence. Query errors
        // above still fail the read, including a missing candidate flow.
        let is_instance: bool = decode_field(row, 0, INVALID_END)?;
        let instance = is_instance.then(|| instance(row)).flatten();
        let unreadable_instance = is_instance && instance.is_none();
        let (current_end, settings) = instance.unzip();
        let stored_schedule = match table::load(tx, flow_id).and_then(|row| {
            row.map(|row| row.compiled().map(compiled_timing))
                .transpose()
        }) {
            Ok(timing) => Some(timing),
            Err(CoreError::Corrupt(_)) => None,
            Err(error) => return Err(error),
        };
        let approved_schedule = if let Some(text) = manifest {
            decode_field::<Option<String>>(row, 6, INVALID_BINDING)
                .and_then(|params| approved_timing(text, params.as_deref()))
                .ok()
                .map(Some)
        } else {
            Some(None)
        };
        let unreadable =
            unreadable_instance || stored_schedule.is_none() || approved_schedule.is_none();
        let stored_schedule = stored_schedule.flatten();
        let approved_schedule = approved_schedule.flatten();
        // The schedule's next fire is mutable and can survive consumption.
        // Require an Upcoming reminder for this flow and time from the offline restore summary.
        let upcoming = match stored_schedule.or(approved_schedule) {
            Some(Timing::OneShot(Some(at))) => self.upcoming.contains(&(flow_id, at)),
            _ => false,
        };
        let facts = Facts {
            unreadable,
            bound_end,
            current_end,
            expired,
            stored_schedule,
            approved_schedule,
            upcoming,
        };
        Ok((facts, settings))
    }
}

fn instance(row: &Row<'_>) -> Option<(CurrentEnd, InstanceSettings)> {
    let end_ms = templates::instance_deadline(row.get(2).ok()?);
    if end_ms.is_some_and(|at| jiff::Timestamp::from_millisecond(at).is_err()) {
        return None;
    }
    Some((
        CurrentEnd {
            end: End {
                incarnation: row.get(1).ok()?,
                end_ms,
            },
            notified: row.get(3).ok()?,
        },
        InstanceSettings {
            params: row.get(4).ok()?,
            grant_guards: row.get(5).ok()?,
        },
    ))
}

fn approved_timing(text: &str, params: Option<&str>) -> Result<Timing> {
    let manifest =
        serde_json::from_str(text).map_err(|_| CoreError::Corrupt(INVALID_MANIFEST.into()))?;
    let Some(mut schedule) = stopped::manifest_schedule(&manifest, INVALID_MANIFEST)? else {
        return Ok(Timing::NotOneShot);
    };
    for field in [&mut schedule.interval, &mut schedule.cron, &mut schedule.tz] {
        if let Some(name) = field
            .as_deref()
            .and_then(|value| value.strip_prefix("$params."))
        {
            *field = Some(
                bound_value(name, params)?
                    .ok_or_else(|| CoreError::Corrupt(INVALID_BINDING.into()))?,
            );
        }
    }
    if let Some(name) = schedule
        .at
        .as_deref()
        .and_then(|at| at.strip_prefix("$params."))
    {
        if name.is_empty() {
            return Err(CoreError::Corrupt(INVALID_MANIFEST.into()));
        }
        let Some(at) = bound_value(name, params)? else {
            return Ok(Timing::OneShot(None));
        };
        schedule.at = Some(at);
    }
    let compiled =
        spec::validate(&schedule).map_err(|_| CoreError::Corrupt(INVALID_MANIFEST.into()))?;
    Ok(compiled_timing(compiled))
}

fn bound_value(name: &str, params: Option<&str>) -> Result<Option<String>> {
    let Some(params) = params else {
        return Ok(None);
    };
    let mut decoder = serde_json::Deserializer::from_str(params);
    let corrupt = |_| CoreError::Corrupt(INVALID_BINDING.into());
    let bindings = templates::decode_params(&mut decoder).map_err(corrupt)?;
    decoder.end().map_err(corrupt)?;
    match bindings.as_ref().and_then(|values| values.get(name)) {
        None | Some(serde_json::Value::Null) => Ok(None),
        Some(value) => value
            .as_str()
            .map(|value| Some(value.to_owned()))
            .ok_or_else(|| CoreError::Corrupt(INVALID_BINDING.into())),
    }
}

fn compiled_timing(compiled: spec::CompiledSchedule) -> Timing {
    match compiled.when {
        spec::When::At { at } => Timing::OneShot(Some(at.as_millisecond())),
        _ => Timing::NotOneShot,
    }
}
