//! One bounded `mail.next_batch` call on the assignment's local source.

use super::{Assignment, counter, valid_id};
use crate::transport::{Transport, WireError};
use serde_json::{Map, Value, json};
use std::time::Instant;

const CAPABILITY: &str = "mail-source/v1";
const METHOD: &str = "mail.next_batch";
// Last millisecond in UTC year 9999.
const MAX_CHECKED_AT_MS: u64 = 253_402_300_799_999;

pub enum Request<'a> {
    FromPosition {
        accepted_position: Option<&'a str>,
        discard_batch_ref: Option<&'a str>,
    },
    SettlePrevious {
        revision: u64,
        position: &'a str,
        batch_ref: &'a str,
        disposition: Disposition,
    },
}

#[derive(Clone, Copy)]
pub enum Disposition {
    Accepted,
    Discard,
}

// Opaque positions and references are not diagnostic data.
#[derive(PartialEq, Eq)]
pub enum Outcome {
    Batch {
        position: String,
        batch_ref: String,
        count: u32,
        checked_at_ms: u64,
    },
    Nothing {
        position: Option<String>,
        more: bool,
    },
    Wait,
    Changed {
        /// The revision that originally offered this batch, not necessarily the current one.
        revision: u64,
        position: String,
        batch_ref: String,
    },
    PositionReset,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    InvalidRequest,
    Unavailable,
    Refused,
    AssignmentNotCurrent,
    SettlementRefused,
    InvalidReply,
}

/// Route only an assignment from the current local registry snapshot. The
/// provider still decides whether that assignment is current at use time.
pub fn next_batch(
    transport: &dyn Transport,
    assignment: &Assignment,
    request: &Request<'_>,
    deadline: Instant,
) -> Result<Outcome, Error> {
    let module_id = assignment.source.module_id();
    if Instant::now() >= deadline
        || assignment.module_id != module_id
        || !transport.cached_catalog_snapshot().is_some_and(|catalog| {
            catalog.module(module_id).is_some_and(|module| {
                module.registration().is_some() && module.provides(CAPABILITY)
            })
        })
    {
        return Err(Error::Unavailable);
    }
    let params = params(assignment, request)?;
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return Err(Error::Unavailable);
    }
    let reply = transport.management_with_timeout(module_id, METHOD, params, remaining);
    if Instant::now() >= deadline {
        return Err(Error::Unavailable);
    }
    let value = reply.map_err(|error| wire_error(error, request))?;
    decode(value, assignment.revision, request)
}

fn params(assignment: &Assignment, request: &Request<'_>) -> Result<Value, Error> {
    if !valid_id(&assignment.assignment_id) {
        return Err(Error::InvalidRequest);
    }
    let mut params = json!({
        "assignment_id": assignment.assignment_id,
        "revision": assignment.revision.to_string(),
        "accepted_position": null,
    });
    match *request {
        Request::FromPosition {
            accepted_position,
            discard_batch_ref,
        } => {
            if !accepted_position.is_none_or(valid_id) || !discard_batch_ref.is_none_or(valid_id) {
                return Err(Error::InvalidRequest);
            }
            params["accepted_position"] = json!(accepted_position);
            if let Some(discard) = discard_batch_ref {
                params["discard_batch_ref"] = json!(discard);
            }
        }
        Request::SettlePrevious {
            revision,
            position,
            batch_ref,
            disposition,
        } => {
            if revision >= assignment.revision || !valid_id(position) || !valid_id(batch_ref) {
                return Err(Error::InvalidRequest);
            }
            params["settle_previous"] = json!({
                "revision": revision.to_string(),
                "position": position,
                "batch_ref": batch_ref,
                "disposition": match disposition {
                    Disposition::Accepted => "accepted",
                    Disposition::Discard => "discard",
                },
            });
        }
    }
    Ok(params)
}

fn wire_error(error: WireError, request: &Request<'_>) -> Error {
    match error {
        // Only a definite mismatch lets us ask which batch is still pending.
        // A lost reply requires repeating the same settlement.
        WireError::Refused { code, .. } | WireError::RefusedDetails { code, .. }
            if code == "settlement_refused"
                && matches!(request, Request::SettlePrevious { .. }) =>
        {
            Error::SettlementRefused
        }
        WireError::Refused { code, .. } | WireError::RefusedDetails { code, .. }
            if code == "assignment_not_current" =>
        {
            Error::AssignmentNotCurrent
        }
        WireError::Refused { .. }
        | WireError::RefusedDetails { .. }
        | WireError::RouteRefused { .. }
        | WireError::Typed(_) => Error::Refused,
        WireError::Unreadable(_) => Error::InvalidReply,
        WireError::NeverSent(_)
        | WireError::CatalogWaiting
        | WireError::Unknown(_)
        | WireError::ScopeCut(_)
        | WireError::TimedOut(_) => Error::Unavailable,
    }
}

fn decode(value: Value, revision: u64, request: &Request<'_>) -> Result<Outcome, Error> {
    let Value::Object(mut result) = value else {
        return Err(Error::InvalidReply);
    };
    let (accepted, old_ref, previous) = match *request {
        Request::FromPosition {
            accepted_position,
            discard_batch_ref,
        } => (accepted_position, discard_batch_ref, None),
        Request::SettlePrevious {
            position,
            batch_ref,
            ..
        } => (None, Some(batch_ref), Some(position)),
    };
    let kind = result.remove("outcome");
    let outcome = match kind.as_ref().and_then(Value::as_str) {
        Some("batch") => {
            let position = take_id(&mut result, "position")?;
            let batch_ref = take_id(&mut result, "batch_ref")?;
            let count = take_uint(&mut result, "count")?;
            let checked_at_ms = take_uint(&mut result, "checked_at_ms")?;
            if accepted == Some(position.as_str())
                || previous == Some(position.as_str())
                || old_ref == Some(batch_ref.as_str())
                || !(1..=9_999).contains(&count)
                || checked_at_ms > MAX_CHECKED_AT_MS
            {
                return Err(Error::InvalidReply);
            }
            Outcome::Batch {
                position,
                batch_ref,
                count: u32::try_from(count).map_err(|_| Error::InvalidReply)?,
                checked_at_ms,
            }
        }
        Some("nothing") => {
            let position = match result.remove("position") {
                Some(Value::Null) if accepted.is_none() => None,
                value => Some(id(value)?),
            };
            let Some(Value::Bool(more)) = result.remove("more") else {
                return Err(Error::InvalidReply);
            };
            if (more && position.as_deref() == accepted)
                || (previous.is_some() && position.as_deref() == previous)
            {
                return Err(Error::InvalidReply);
            }
            Outcome::Nothing { position, more }
        }
        Some("not_now") => not_now(&mut result, revision)?,
        _ => return Err(Error::InvalidReply),
    };
    if !result.is_empty() {
        return Err(Error::InvalidReply);
    }
    Ok(outcome)
}

fn not_now(result: &mut Map<String, Value>, revision: u64) -> Result<Outcome, Error> {
    let Some(Value::Object(mut state)) = result.remove("state") else {
        return Err(Error::InvalidReply);
    };
    let original = state.remove("revision");
    let code = state
        .get("code")
        .and_then(Value::as_str)
        .filter(|code| valid_id(code))
        .ok_or(Error::InvalidReply)?;
    // Drop provider-local state details. Only a changed batch can identify
    // an outstanding range, and it can be from an earlier edit.
    match code {
        "batch_changed" => {
            // Only a range left over from an edit carries its own revision.
            let original = match original {
                None => revision,
                Some(value) => counter(value)
                    .ok()
                    .filter(|&old| old < revision)
                    .ok_or(Error::InvalidReply)?,
            };
            Ok(Outcome::Changed {
                revision: original,
                position: take_id(result, "position")?,
                batch_ref: take_id(result, "batch_ref")?,
            })
        }
        _ if original.is_some() => Err(Error::InvalidReply),
        "position_reset" => Ok(Outcome::PositionReset),
        _ => Ok(Outcome::Wait),
    }
}

fn id(value: Option<Value>) -> Result<String, Error> {
    match value {
        Some(Value::String(value)) if valid_id(&value) => Ok(value),
        _ => Err(Error::InvalidReply),
    }
}

fn take_id(object: &mut Map<String, Value>, key: &str) -> Result<String, Error> {
    id(object.remove(key))
}

fn take_uint(object: &mut Map<String, Value>, key: &str) -> Result<u64, Error> {
    object
        .remove(key)
        .and_then(|value| value.as_u64())
        .ok_or(Error::InvalidReply)
}

#[cfg(test)]
mod tests;
