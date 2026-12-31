//! Revalidate the pending review after checking the registered restore service.

use basal_core::restore_at_rest::review::{Finding, PageError, Review};

use super::{
    Caller, OpError, OpResult, Request, evidence, invalid_params, not_ready, rows::Rechecked,
};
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
        Request::Page { .. } | Request::Submit { .. } => {
            unreachable!("only review status reaches this projection")
        }
    }
}

pub(super) fn page(module: &Module, run: &str, review_id: &str, offset: usize) -> OpResult {
    let page = module
        .read_restore_rows(true, |_, review| {
            Ok(review.map(|review| review.page(run, review_id, offset)))
        })
        .map_err(|error| evidence::core_error(module, error))?
        .ok_or_else(evidence::changed)?;
    page.map_err(|error| match error {
        PageError::Stale => evidence::changed(),
        PageError::InvalidOffset => invalid_params("Invalid restore review page offset."),
        PageError::EnvelopeTooLarge | PageError::RowTooLarge => evidence::internal(),
    })
}

fn current_review(
    module: &Module,
    request: &Request,
    run: &str,
    review_id: &str,
    findings: &[Finding],
) -> Result<Option<Box<Review>>, OpError> {
    match module.remember_restore_review(run, review_id, findings)? {
        Rechecked::Released => Ok(None),
        Rechecked::DifferentRun => Err(match request {
            Request::Status {} => not_ready(&Caller::Operator),
            _ => evidence::changed(),
        }),
        Rechecked::Current(review) => Ok(Some(review)),
        Rechecked::Changed => Err(match request {
            Request::Status {} | Request::Run { .. } => not_ready(&Caller::Operator),
            _ => evidence::changed(),
        }),
    }
}
