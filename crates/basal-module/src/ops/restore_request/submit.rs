use std::sync::Arc;

use basal_core::restore_at_rest::{FinishDecision, FinishOutcome, ReleaseChoice, review::Finding};
use subc_client_rs::ModuleHandle;

use super::{OpResult, evidence};
use crate::{module::Module, restore_service};

pub(super) async fn record(
    module: Arc<Module>,
    service: ModuleHandle,
    run: String,
    review_id: String,
    choice: ReleaseChoice,
    findings: Vec<Finding>,
    computed_id: String,
) -> OpResult {
    // Keep the restart with the commit so losing the request cannot separate them.
    tokio::spawn(async move {
        let outcome = evidence::blocking(move || {
            let outcome = module
                .finish_restore(
                    &run,
                    FinishDecision::Reviewed {
                        review_id: &review_id,
                        choice,
                        findings: &findings,
                    },
                )
                .map_err(|error| evidence::core_error(&module, error))?;
            match outcome {
                FinishOutcome::Recorded { .. } => module.forget_restore_review(),
                FinishOutcome::Changed => {
                    // A stale choice can still have produced the current review.
                    module.remember_restore_review(&run, &computed_id, &findings)?;
                }
                FinishOutcome::Repeat { .. } => {}
            }
            Ok(outcome)
        })
        .await?;
        match outcome {
            FinishOutcome::Recorded {
                receipt: Some(receipt),
            } => {
                let _ = restore_service::request_restart(&service).await;
                Ok(receipt)
            }
            FinishOutcome::Repeat {
                receipt: Some(receipt),
            } => Ok(receipt),
            FinishOutcome::Changed => Err(evidence::changed()),
            FinishOutcome::Recorded { receipt: None } | FinishOutcome::Repeat { receipt: None } => {
                Err(evidence::internal())
            }
        }
    })
    .await
    .map_err(|_| evidence::internal())?
}
