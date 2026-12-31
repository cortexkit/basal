//! Timing facts use the committed cutoff and the bound reminders, not the clock.

use std::collections::BTreeSet;

use rusqlite::Transaction;

use crate::{CoreError, Result, schedule::spec, templates};

use crate::restore_at_rest::{
    ReminderOutcome,
    binding::Binding,
    stopped,
    watermark::{EndFact, reminder_outcome},
};

use super::decode_field;

const INVALID_SCHEDULE: &str = "invalid restore candidate schedule";
const INVALID_MANIFEST: &str = "invalid restore candidate approved schedule";
const INVALID_BINDING: &str = "invalid restore candidate one-shot binding";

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
        !self.expired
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
    own_computer: bool,
}

impl<'a> ReviewTimes<'a> {
    pub(super) fn new(binding: &'a Binding, cutoff: i64) -> Self {
        Self {
            cutoff,
            ends: binding.watermark.end_facts(),
            own_computer: !binding.summary.replacement_checks_pending,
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

        let mut statement = tx.prepare_cached(
            "SELECT i.flow_id IS NOT NULL,i.incarnation,i.expires_at,i.expiry_notified,i.params,
                    s.flow_id IS NOT NULL,s.spec,i.grant_guards
             FROM flows f LEFT JOIN template_instances i USING(flow_id)
                          LEFT JOIN schedules s USING(flow_id)
             WHERE f.flow_id=?1",
        )?;
        let mut query = statement.query([flow_id])?;
        let row = query
            .next()?
            .ok_or_else(|| CoreError::Corrupt("missing restore candidate flow".into()))?;
        const INVALID_END: &str = "invalid restore candidate instance end";
        let (current_end, settings) = if decode_field(row, 0, INVALID_END)? {
            let end = End {
                incarnation: decode_field(row, 1, INVALID_END)?,
                end_ms: templates::instance_deadline(decode_field(row, 2, INVALID_END)?),
            };
            let notified = decode_field(row, 3, INVALID_END)?;
            let settings = InstanceSettings {
                params: decode_field(row, 4, INVALID_BINDING)?,
                grant_guards: decode_field(row, 7, "invalid restore candidate grant guards")?,
            };
            (Some(CurrentEnd { end, notified }), Some(settings))
        } else {
            (None, None)
        };
        let stored_schedule = if decode_field(row, 5, INVALID_SCHEDULE)? {
            let text: String = decode_field(row, 6, INVALID_SCHEDULE)?;
            Some(stored_timing(&text)?)
        } else {
            None
        };
        let approved_schedule = if let Some(text) = manifest {
            match approved_timing(text, settings.as_ref().map(|s| s.params.as_str())) {
                Ok(timing) => Some(timing),
                // Keep the row so the own-computer checker can refuse the
                // unreadable manifest instead of losing the entire review.
                Err(CoreError::Corrupt(reason))
                    if self.own_computer
                        && reason == INVALID_MANIFEST
                        && crate::Manifest::parse_stored(text).is_err() =>
                {
                    None
                }
                Err(error) => return Err(error),
            }
        } else {
            None
        };
        // The schedule's next fire is mutable and can survive consumption.
        // Require an Upcoming reminder for this flow and time from the offline restore summary.
        let upcoming = match stored_schedule.or(approved_schedule) {
            Some(Timing::OneShot(Some(at))) => self.upcoming.contains(&(flow_id, at)),
            _ => false,
        };
        let facts = Facts {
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

fn stored_timing(text: &str) -> Result<Timing> {
    if !text.trim_start().starts_with('{') {
        return Err(CoreError::Corrupt(INVALID_SCHEDULE.into()));
    }
    let compiled = spec::parse(text).map_err(|_| CoreError::Corrupt(INVALID_SCHEDULE.into()))?;
    Ok(compiled_timing(compiled))
}

fn approved_timing(text: &str, params: Option<&str>) -> Result<Timing> {
    let manifest =
        serde_json::from_str(text).map_err(|_| CoreError::Corrupt(INVALID_MANIFEST.into()))?;
    let Some(mut schedule) = stopped::manifest_schedule(&manifest, INVALID_MANIFEST)
        .map_err(|_| CoreError::Corrupt(INVALID_MANIFEST.into()))?
    else {
        return Ok(Timing::NotOneShot);
    };
    let Some(at) = schedule.at.as_deref() else {
        return Ok(Timing::NotOneShot);
    };
    if let Some(name) = at.strip_prefix("$params.") {
        if name.is_empty() {
            return Err(CoreError::Corrupt(INVALID_MANIFEST.into()));
        }
        let Some(at) = bound_time(name, params)? else {
            return Ok(Timing::OneShot(None));
        };
        schedule.at = Some(at);
    }
    let compiled =
        spec::validate(&schedule).map_err(|_| CoreError::Corrupt(INVALID_MANIFEST.into()))?;
    Ok(compiled_timing(compiled))
}

fn bound_time(name: &str, params: Option<&str>) -> Result<Option<String>> {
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
            .filter(|value| templates::timestamp(value).is_some())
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
