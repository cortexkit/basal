//! Delivery and receipt operations for assigned mail. A missing reply never
//! proves that a notice was not delivered. The driver reconciles it by ID.

use crate::mail_port::Inbox;
use basal_core::mail_notices::{
    CloseAnswer, Delivery, ReadAnswer, Receipt, SubmitAnswer, SubmitRequest, Unavailable,
    WithdrawDone, WithdrawRequest, valid_utc_ms,
};
use basal_host::core_identity::CORE_MODULE;
use basal_host::transport::{Transport, WireError};
use serde::Deserialize;
use serde_json::{Value, json};
use std::sync::Arc;
use std::time::Duration;

pub(crate) const INBOX_CAPABILITY: &str = "mail-notices/v1";

pub struct MailInbox {
    transport: Arc<dyn Transport>,
}

impl MailInbox {
    pub fn new(transport: Arc<dyn Transport>) -> Self {
        Self { transport }
    }

    fn call<T: serde::de::DeserializeOwned>(
        &self,
        method: &str,
        params: Value,
    ) -> Result<T, Failure> {
        let catalog = self
            .transport
            .cached_catalog_snapshot()
            .ok_or(Failure::Lost)?;
        let Some(module) = catalog.module(CORE_MODULE) else {
            return Err(Failure::Lost);
        };
        if module.registration().is_none() || !module.provides(INBOX_CAPABILITY) {
            return Err(Failure::Lost);
        }
        let body = self
            .transport
            .management_with_timeout(CORE_MODULE, method, params, Duration::from_secs(5))
            .map_err(Failure::from)?;
        if !body.is_object() {
            return Err(Failure::Lost);
        }
        serde_json::from_value(body).map_err(|_| Failure::Lost)
    }
}

enum Failure {
    Lost,
    Conflict,
    AssignmentsUnknown,
}

impl From<WireError> for Failure {
    fn from(error: WireError) -> Self {
        let code = match error {
            WireError::Refused { code, .. } | WireError::RefusedDetails { code, .. } => code,
            _ => return Self::Lost,
        };
        match code.as_str() {
            "batch_conflict" => Self::Conflict,
            "assignments_unknown" => Self::AssignmentsUnknown,
            _ => Self::Lost,
        }
    }
}

#[derive(Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
enum Submission {
    Accepted { accepted_at_ms: i64, replayed: bool },
    Closed {},
    AssignmentNotCurrent {},
    EarlierWaiting { batch_id: String },
}

#[derive(Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
enum Status {
    Waiting { accepted_at_ms: i64 },
    Delivered { accepted_at_ms: i64 },
    Withdrawn { accepted_at_ms: i64 },
    Closed {},
    Unknown {},
}

impl Status {
    fn receipt(self) -> Result<Receipt, Unavailable> {
        let (delivery, accepted_at_ms) = match self {
            Self::Waiting { accepted_at_ms } => (Delivery::Waiting, accepted_at_ms),
            Self::Delivered { accepted_at_ms } => (Delivery::Delivered, accepted_at_ms),
            Self::Withdrawn { accepted_at_ms } => (Delivery::Withdrawn, accepted_at_ms),
            Self::Closed {} | Self::Unknown {} => return Err(Unavailable),
        };
        if !valid_utc_ms(accepted_at_ms) {
            return Err(Unavailable);
        }
        Ok(Receipt {
            accepted_at_ms,
            delivery,
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Withdrawal {
    #[serde(rename = "withdrawn")]
    _withdrawn: bool,
}

fn token(value: &str, max: usize) -> bool {
    (1..=max).contains(&value.len()) && value.bytes().all(|b| b.is_ascii_graphic())
}

fn receipt_key(id: &str) -> Result<Value, Unavailable> {
    if !token(id, 200) {
        return Err(Unavailable);
    }
    Ok(json!({"batch_id":id}))
}

impl Inbox for MailInbox {
    fn submit(&mut self, request: SubmitRequest<'_>) -> Result<SubmitAnswer, Unavailable> {
        let route = request.assignment();
        if !token(request.batch_id(), 200)
            || !token(&route.identity.assignment_id, 256)
            || !token(request.reference(), 256)
        {
            return Err(Unavailable);
        }
        // Agent Coordination derives the recipient from the assignment. A
        // caller-supplied recipient ID would be a second source of authority.
        let params = json!({
            "batch_id":request.batch_id(), "assignment_id":route.identity.assignment_id,
            "revision":route.revision.to_string(), "source":route.identity.source.as_str(),
            "address":route.address, "count":request.count(),
            "checked_at_ms":request.checked_at_ms(), "reference":request.reference(),
        });
        match self.call("mail_notice.submit", params) {
            Ok(Submission::Accepted {
                accepted_at_ms,
                replayed,
            }) if valid_utc_ms(accepted_at_ms) => Ok(SubmitAnswer::Accepted {
                accepted_at_ms,
                replayed,
            }),
            Ok(Submission::Closed {}) => Ok(SubmitAnswer::Closed),
            Ok(Submission::AssignmentNotCurrent {}) => Ok(SubmitAnswer::AssignmentNotCurrent),
            Ok(Submission::EarlierWaiting { batch_id }) if token(&batch_id, 200) => {
                Ok(SubmitAnswer::EarlierWaiting { batch_id })
            }
            Err(Failure::Conflict) => Ok(SubmitAnswer::BatchConflict),
            Err(Failure::AssignmentsUnknown) => Ok(SubmitAnswer::AssignmentsUnknown),
            _ => Err(Unavailable),
        }
    }

    fn read(&mut self, batch_id: &str) -> Result<ReadAnswer, Unavailable> {
        match self.call("mail_notice.read", receipt_key(batch_id)?) {
            Ok(Status::Closed {}) => Ok(ReadAnswer::Closed),
            Ok(Status::Unknown {}) => Ok(ReadAnswer::Unknown),
            Ok(status) => Ok(ReadAnswer::Receipt(status.receipt()?)),
            Err(_) => Err(Unavailable),
        }
    }

    fn close(&mut self, batch_id: &str) -> Result<CloseAnswer, Unavailable> {
        match self.call("mail_notice.close", receipt_key(batch_id)?) {
            Ok(Status::Closed {}) => Ok(CloseAnswer::Closed),
            Ok(status) => Ok(CloseAnswer::Receipt(status.receipt()?)),
            Err(Failure::Conflict) => Ok(CloseAnswer::BatchConflict),
            Err(_) => Err(Unavailable),
        }
    }

    fn withdraw(&mut self, request: WithdrawRequest<'_>) -> Result<WithdrawDone, Unavailable> {
        if !token(request.assignment_id, 256) {
            return Err(Unavailable);
        }
        let params =
            json!({"assignment_id":request.assignment_id,"revision":request.revision.to_string()});
        // No waiting notice is also a completed withdrawal. Only the receipt
        // says whether delivery won the race.
        self.call::<Withdrawal>("mail_notice.withdraw", params)
            .map(|_| WithdrawDone)
            .map_err(|_| Unavailable)
    }
}

#[cfg(test)]
mod tests;
