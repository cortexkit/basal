//! Revalidate the pending review after checking the registered restore service.

use basal_core::restore_at_rest::review::{Finding, Join, PageError, Review};

use super::{OpError, OpResult, Request, evidence, invalid_params};
use crate::module::Module;

pub(super) fn answer(
    module: &Module,
    request: &Request,
    run: &str,
    review_id: &str,
    findings: &[Finding],
) -> OpResult {
    let Some(review) = current_review(module, request, run, review_id, findings)? else {
        return evidence::released(module, request);
    };
    match request {
        Request::Status {} | Request::Run { .. } => Ok(review.status()),
        Request::Page {
            run,
            review_id,
            offset,
        } => review
            .page(run, review_id, *offset)
            .map_err(|error| match error {
                PageError::Stale => evidence::changed(),
                PageError::InvalidOffset => invalid_params("Invalid restore review page offset."),
                PageError::EnvelopeTooLarge | PageError::RowTooLarge => evidence::internal(),
            }),
        Request::Submit { .. } => unreachable!("only read requests reach this projection"),
    }
}

fn current_review(
    module: &Module,
    request: &Request,
    run: &str,
    review_id: &str,
    findings: &[Finding],
) -> Result<Option<Review>, OpError> {
    let Some(snapshot) = evidence::read_snapshot(module)? else {
        return Ok(None);
    };
    if snapshot.run_id() != run {
        return Err(match request {
            Request::Status {} => OpError::restore_pending(),
            _ => evidence::changed(),
        });
    }
    let joined = snapshot
        .join(findings)
        .map_err(|error| evidence::core_error(module, error))?;
    match joined {
        Join::Review(review) if review.review_id() == review_id => Ok(Some(review)),
        _ => Err(match request {
            Request::Status {} | Request::Run { .. } => OpError::restore_pending(),
            _ => evidence::changed(),
        }),
    }
}
