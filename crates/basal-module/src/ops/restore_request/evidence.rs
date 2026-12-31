//! Read local restore state and validate one request's independent findings.

use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};

use basal_core::{
    CoreError,
    restore_at_rest::{
        ReleaseChoice, released_receipt,
        review::{self, Checks, Finding, Join, Review, Snapshot},
    },
};
use serde_json::{Value, json};

use super::{Caller, Choice, OpError, Request};
use crate::{module::Module, serve::WireRequest};

#[cfg(test)]
#[path = "evidence_tests.rs"]
mod tests;

const BATCH_BUDGET: Duration = Duration::from_secs(5);
pub(super) type CheckBatch = Result<Vec<([u8; 32], Checks)>, CoreError>;

pub(super) enum Prepared {
    Answer(Value),
    Held {
        request: Request,
        run: String,
        findings: Vec<Finding>,
        review: Box<Review>,
    },
}

pub(super) async fn prepare(
    module: Arc<Module>,
    caller: &Caller,
    wire: &WireRequest,
    frame: &[u8],
    check: impl FnOnce(&Snapshot, Instant) -> CheckBatch + Send + 'static,
) -> Result<Prepared, OpError> {
    let request = Request::parse(caller, wire, frame)?;
    blocking(move || {
        if let Request::Page {
            run,
            review_id,
            offset,
        } = &request
        {
            return super::read::page(&module, run, review_id, *offset).map(Prepared::Answer);
        }
        let Some(snapshot) = read_snapshot(&module)? else {
            return released(&module, &request).map(Prepared::Answer);
        };
        let run = snapshot.run_id();
        if request.named_run().is_some_and(|named| named != run) {
            return Err(changed());
        }
        if snapshot.held_count() == 0 {
            return Err(super::not_ready(&Caller::Operator));
        }
        let (findings, review) = if let Request::Submit {
            review_id,
            choice: Choice::KeepAllOff,
            ..
        } = &request
        {
            // Nothing is being authorized to run, so reuse the evidence from
            // the review the person saw. The writer also rechecks it locally.
            let Some(rechecked) = module.saved_restore_findings(&snapshot, review_id)? else {
                return released(&module, &request).map(Prepared::Answer);
            };
            rechecked
        } else {
            gather(&module, &snapshot, Instant::now() + BATCH_BUDGET, check)?
        };
        Ok(Prepared::Held {
            request,
            run: run.to_owned(),
            findings,
            review: Box::new(review),
        })
    })
    .await
}

pub(super) async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, OpError> + Send + 'static,
) -> Result<T, OpError> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|_| internal())?
}

pub(super) fn read_snapshot(module: &Module) -> Result<Option<Snapshot>, OpError> {
    review::read_store(module.rt.store()).map_err(|error| core_error(module, error))
}

pub(super) fn released(module: &Module, request: &Request) -> Result<Value, OpError> {
    let run = match request {
        Request::Status {} if module.automations_held() => {
            return Err(OpError::restore_pending().awaiting_restore_restart());
        }
        Request::Status {} => return Ok(json!({"restore": null})),
        Request::Page { .. } => return Err(changed()),
        Request::Run { run } | Request::Submit { run, .. } => run,
    };
    let receipt = module
        .rt
        .store()
        .read(|conn| released_receipt(conn, run))
        .map_err(|error| core_error(module, error))?
        .ok_or_else(changed)?;
    if let Request::Submit {
        review_id, choice, ..
    } = request
        && (receipt["review_id"] != *review_id
            || receipt["choice"] != json!(ReleaseChoice::from(choice)))
    {
        return Err(changed());
    }
    Ok(receipt)
}

fn gather(
    module: &Module,
    snapshot: &Snapshot,
    deadline: Instant,
    check: impl FnOnce(&Snapshot, Instant) -> CheckBatch,
) -> Result<(Vec<Finding>, Review), OpError> {
    let batch = check(snapshot, deadline);

    let mut by_digest = HashMap::new();
    for (digest, checks) in batch.map_err(|error| core_error(module, error))? {
        if by_digest.insert(digest, checks).is_some() {
            return Err(internal());
        }
    }
    if by_digest.len() != snapshot.held_count()
        || snapshot
            .candidates()
            .any(|row| !by_digest.contains_key(&row.digest))
    {
        return Err(internal());
    }

    let findings = snapshot.gather(module.flow_transport.as_ref(), deadline, |row| {
        by_digest
            .remove(&row.digest)
            .expect("validated checker key")
    });
    let review = match snapshot
        .join(&findings)
        .map_err(|error| core_error(module, error))?
    {
        Join::Review(review) => review,
        Join::Rejected(_) => return Err(internal()),
    };
    Ok((findings, review))
}

pub(super) fn core_error(module: &Module, error: CoreError) -> OpError {
    const STORE_FAILURE: &str = "Restore review storage failed.";
    let error = match error {
        CoreError::Cut => CoreError::Cut,
        // The store-failure path logs its input, so redact before handing it off.
        CoreError::StoreFault { kind, .. } => CoreError::StoreFault {
            kind,
            detail: STORE_FAILURE.into(),
        },
        error if error.is_storage() => CoreError::Store(STORE_FAILURE.into()),
        CoreError::Unavailable(_) => return super::not_ready(&Caller::Operator),
        _ => return internal(),
    };
    let mut refusal = module.core_error(error);
    refusal.message = STORE_FAILURE.into();
    refusal
}

pub(super) fn changed() -> OpError {
    use crate::flow_causes::{self, Fact, Stage};
    flow_causes::with_error_cause(
        OpError::new(
            "restore_changed",
            "Something changed since you opened this review. Look at it again.",
        ),
        Fact::RestoreChanged,
        Stage::Read,
    )
}

pub(super) fn internal() -> OpError {
    OpError::new("internal", "Restore review could not be completed.")
}
