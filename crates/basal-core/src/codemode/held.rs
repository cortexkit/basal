//! Custody of onward calls. Cursors belong to basal, not to an individual run:
//! one provider page can contain results from several concurrently running scopes.

use super::*;
use cortexkit_role_tool_provider::late_results::{
    AckRequest, CURSOR_INCARNATION_CHANGED, Cursor, EntryKind, IntakeKey, LateEntry,
    LateResultsRequest,
};
use cortexkit_role_tool_provider::scope::ScopeIdentity;

#[cfg(test)]
pub(super) use basal_host::tool_reply::classify;
pub(super) use basal_host::tool_reply::{Decoded, Reply, decode};

#[path = "custody.rs"]
mod custody;
pub(super) use custody::{Custody, Target};

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum IntakeIdentity {
    Event(IntakeKey),
    Raw { provider: String, digest: [u8; 32] },
}

pub(super) fn intake_identity(provider: &str, raw: &Value) -> IntakeIdentity {
    if let (Some(custodian), Some(call_key), Some(event_id)) = (
        raw.get("custodian").and_then(Value::as_str),
        raw.get("call_key").and_then(Value::as_str),
        raw.get("event_id").and_then(Value::as_str),
    ) {
        return IntakeIdentity::Event(IntakeKey {
            provider: provider.into(),
            custodian: custodian.into(),
            call_key: call_key.into(),
            event_id: event_id.into(),
        });
    }
    // The transport already decoded JSON. Hash its stable raw-entry bytes,
    // not the decoder's error text, so retries retain their identity even when
    // a missing or malformed event id prevents an ordinary intake key.
    use sha2::{Digest, Sha256};
    IntakeIdentity::Raw {
        provider: provider.into(),
        digest: Sha256::digest(serde_json::to_vec(raw).expect("JSON value serializes")).into(),
    }
}

pub(super) enum Update<T = Late> {
    Final(T),
    Held(cortexkit_role_tool_provider::result::HeldReply),
    Malformed(String),
}

pub(super) const NOT_STARTED: &str = "not_started";
pub(super) const DID_NOT_START: &str = "provider did not start the call";

/// What a late entry that ends its call says, as the provider sent it.
pub(super) enum Late {
    NotStarted {
        reason: Option<String>,
        detail: Option<Value>,
    },
    Reply(Decoded),
    /// The provider kept no result, but perhaps a word on how the call ended.
    Reduced(Option<String>),
    Expired,
}

impl Late {
    /// The outcome of the call, with `map_answer` for a result.
    pub(super) fn map(
        self,
        map_answer: impl FnOnce(std::result::Result<Value, WireError>) -> Mapped,
    ) -> Mapped {
        match self {
            Self::NotStarted { reason, detail } => {
                let message = why_not_started(reason.as_deref(), detail.as_ref());
                let mut mapped = Mapped::never_ran(NOT_STARTED, &message);
                mapped.detail = detail;
                mapped
            }
            Self::Reply(reply) => match reply.into_reply() {
                Reply::Final(result) => map_answer(result),
                Reply::Held { .. } => Mapped::rejected(
                    Outcome::OutcomeUnknown,
                    "reply_unreadable",
                    "a late result cannot hold the call again",
                ),
            },
            Self::Reduced(outcome) => Mapped::rejected(
                Outcome::OutcomeUnknown,
                "result_reduced",
                &without_result(outcome.as_deref()),
            ),
            Self::Expired => Mapped::rejected(
                Outcome::OutcomeUnknown,
                "result_expired",
                "provider result expired before intake",
            ),
        }
    }
}

/// The program reads this in its caught error. A reason that isn't known here
/// is passed on as the provider sent it.
fn why_not_started(reason: Option<&str>, detail: Option<&Value>) -> String {
    let consent = detail.and_then(|detail| detail["consent"].as_str());
    match (reason, consent) {
        (Some("denied"), _) => "the person said no, so nothing was done".into(),
        (Some("expired"), _) => "the person didn't answer in time, so nothing was done".into(),
        (Some("withdrawn"), Some("outdated")) => {
            "the approval card was out of date, so nothing was done; call again, and the person is asked anew".into()
        }
        (Some(reason), _) => format!("{DID_NOT_START}: {reason}"),
        (None, _) => DID_NOT_START.into(),
    }
}

/// How a call ended whose result the provider didn't keep.
fn without_result(outcome: Option<&str>) -> String {
    match outcome {
        Some("ok") => "the call was done, but its result is lost; don't repeat it".into(),
        Some("error") => "the call was made and failed, and what it said is lost; look before you call again".into(),
        None | Some("outcome_unknown") => "the result is lost, and the provider can't say whether the call was done; look before you call again".into(),
        Some(other) => format!("the result is lost, and the provider says only \"{other}\"; look before you call again"),
    }
}

pub(super) fn read_entry(
    entry: LateEntry,
    format: Option<&cortexkit_role_tool_provider::result::ResultFormat>,
) -> Option<Update> {
    if entry.kind() == EntryKind::Held {
        return Some(match entry.validate().and_then(|()| entry.held()) {
            Ok(Some(held)) => Update::Held(held),
            Ok(None) => unreachable!("held entry has no held kind"),
            Err(error) => {
                tracing::warn!(?error, "skipping malformed held update");
                Update::Malformed(error.to_string())
            }
        });
    }
    Some(Update::Final(match entry.kind() {
        EntryKind::NotStarted => Late::NotStarted {
            detail: entry.extra.get("detail").cloned(),
            reason: entry.reason,
        },
        EntryKind::Result if !entry.reduced && entry.result.is_some() => {
            Late::Reply(decode(entry.result.unwrap(), format))
        }
        EntryKind::Result => Late::Reduced(entry.outcome),
        EntryKind::Expired => Late::Expired,
        // Progress and future non-result kinds are consumed without settling the call.
        _ => {
            tracing::debug!(kind = entry.kind, "skipping non-terminal late entry");
            return None;
        }
    }))
}

#[cfg(test)]
pub(super) fn map_entry(
    entry: LateEntry,
    format: Option<&cortexkit_role_tool_provider::result::ResultFormat>,
) -> Option<Update<Mapped>> {
    Some(match read_entry(entry, format)? {
        Update::Final(late) => Update::Final(late.map(map_answer)),
        Update::Held(held) => Update::Held(held),
        Update::Malformed(message) => Update::Malformed(message),
    })
}

/// What a provider says about a held call that is taken back.
pub(super) enum Withdrawal {
    /// The call never ran and never will.
    NotRun,
    /// The call had already ended with this answer.
    Completed(Value),
    /// Nobody can say whether the call ran.
    Unknown(&'static str),
}

/// Takes back a held call. The answer has a short deadline of its own, because
/// the run is ending or its program waits for it. Asking again to take
/// it back never resends the tool action.
pub(super) fn withdraw(
    transport: &dyn Transport,
    route: &str,
    module: &str,
    request: cortexkit_role_tool_provider::withdraw::WithdrawArguments,
    mut options: basal_host::transport::RunToolOptions,
    reason: Option<&str>,
) -> Withdrawal {
    use cortexkit_role_tool_provider::withdraw::{
        CompletedResult, WithdrawAnswer, refuses_the_reason,
    };
    let mut request = match reason {
        Some(reason) => request.with_reason(reason),
        None => request,
    };
    let until = Instant::now() + Duration::from_secs(2);
    let mut backoff = Duration::from_millis(25);
    loop {
        options.reply_timeout = until.saturating_duration_since(Instant::now());
        let reply = transport.role_for_run(
            route,
            module,
            "tool.withdraw",
            serde_json::to_value(&request).unwrap(),
            &options,
        );
        match reply {
            Err(WireError::RefusedDetails {
                code,
                message,
                detail,
            }) if request.reason.is_some()
                && Instant::now() < until
                && refuses_the_reason(
                    &subc_protocol::ErrorBody::new(code.clone(), message.clone())
                        .with_detail(detail.clone()),
                ) =>
            {
                request.reason = None;
            }
            Err(error) if transient(&error) && Instant::now() + backoff < until => {
                thread::sleep(backoff);
                backoff = (backoff * 2).min(Duration::from_millis(200));
            }
            Ok(value) => {
                return match WithdrawAnswer::decode(&value) {
                    Ok(WithdrawAnswer::Completed {
                        result: CompletedResult::Retained(result),
                    }) => Withdrawal::Completed(result),
                    Ok(answer) if answer.guarantees_not_run() => Withdrawal::NotRun,
                    _ => Withdrawal::Unknown("provider could not prove the action's outcome"),
                };
            }
            Err(_) => return Withdrawal::Unknown("withdrawal outcome is unknown"),
        }
    }
}

fn transient(error: &WireError) -> bool {
    match error {
        WireError::TimedOut(_) | WireError::Unknown(_) => true,
        WireError::Typed(error) => matches!(
            error.reason,
            basal_host::flow_refusal::RefusalReason::ScopeNotSynced
                | basal_host::flow_refusal::RefusalReason::ScopeChanged
        ),
        WireError::Refused { code, .. } | WireError::RefusedDetails { code, .. } => {
            cortexkit_role_tool_provider::errors::is_transient(code)
        }
        _ => false,
    }
}

#[cfg(test)]
#[path = "custody_intake_tests.rs"]
mod intake_tests;

#[cfg(test)]
#[path = "held_cursor_tests.rs"]
mod tests;
