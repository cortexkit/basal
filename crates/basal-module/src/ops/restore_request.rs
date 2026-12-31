//! Operator requests for the pending review or the last saved answer.

use std::{sync::Arc, time::Instant};

use basal_core::restore_at_rest::{ReleaseChoice, review::Snapshot};
use basal_host::install_settings::ReviewWorkspaces;
use serde::Deserialize;
#[cfg(test)]
use subc_client_rs::ModuleHandle;

use super::{Caller, OpError, OpResult, invalid_params, phone_flows};
use crate::{module::Module, restore_service, serve::WireRequest};

mod evidence;
mod read;
mod rows;
mod submit;

pub(crate) use rows::RowReviewCache;

pub(crate) fn not_ready(caller: &Caller) -> OpError {
    use crate::flow_causes::{self, Fact, Stage};
    let mut error = OpError::restore_pending();
    error.message = "The review isn't ready yet. Try again in a moment.".into();
    flow_causes::error(caller, error, Fact::RestoreReviewNotReady, Stage::Read)
}

#[cfg(test)]
#[path = "restore_request/read_tests.rs"]
mod read_tests;

#[cfg(test)]
#[path = "restore_request/submit_tests.rs"]
mod submit_tests;

#[cfg(test)]
#[path = "restore_request/joined_tests.rs"]
mod joined_tests;

#[cfg(test)]
#[path = "restore_request/composed_tests.rs"]
mod composed_tests;

pub(crate) async fn handle(
    module: Arc<Module>,
    caller: &Caller,
    wire: &WireRequest,
    frame: &[u8],
    service: &restore_service::Connection,
) -> OpResult {
    let checker = module.clone();
    handle_with_checks(
        module,
        caller,
        wire,
        frame,
        service,
        move |snapshot, deadline| {
            let settings = checker.install_settings.read();
            let transport = checker.flow_transport.as_ref();
            snapshot.restoration_checks(
                &checker.rt,
                transport,
                settings.as_ref(),
                &ReviewWorkspaces::new(transport, deadline),
                deadline,
                &checker.restore_review.keys,
            )
        },
    )
    .await
}

async fn handle_with_checks(
    module: Arc<Module>,
    caller: &Caller,
    wire: &WireRequest,
    frame: &[u8],
    service: &restore_service::Connection,
    check: impl FnOnce(&Snapshot, Instant) -> evidence::CheckBatch + Send + 'static,
) -> OpResult {
    use evidence::Prepared;

    match evidence::prepare(module.clone(), caller, wire, frame, check).await? {
        Prepared::Answer(answer) => Ok(answer),
        Prepared::Held {
            request,
            run,
            findings,
            review,
        } => {
            restore_service::check_finished(service.handle(), &run)
                .await
                .map_err(|_| not_ready(caller))?;
            match request {
                Request::Submit {
                    review_id, choice, ..
                } => {
                    submit::record(
                        module,
                        service.clone(),
                        run,
                        review_id,
                        (&choice).into(),
                        findings,
                        review.review_id().to_owned(),
                    )
                    .await
                }
                request => {
                    evidence::blocking(move || {
                        read::answer(&module, &request, &run, review.review_id(), &findings)
                    })
                    .await
                }
            }
        }
    }
}

#[derive(Deserialize, PartialEq, Eq, Debug)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Choice {
    SwitchBackOn,
    KeepAllOff,
}

impl From<&Choice> for ReleaseChoice {
    fn from(choice: &Choice) -> Self {
        match choice {
            Choice::SwitchBackOn => Self::SwitchBackOn,
            Choice::KeepAllOff => Self::KeepAllOff,
        }
    }
}

#[derive(Deserialize, PartialEq, Eq, Debug)]
#[serde(untagged, deny_unknown_fields)]
pub(crate) enum Request {
    Status {},
    Run {
        run: String,
    },
    Page {
        run: String,
        review_id: String,
        offset: usize,
    },
    Submit {
        run: String,
        review_id: String,
        choice: Choice,
    },
}

impl Request {
    fn named_run(&self) -> Option<&str> {
        match self {
            Self::Status {} => None,
            Self::Run { run } | Self::Page { run, .. } | Self::Submit { run, .. } => Some(run),
        }
    }

    /// Decode from the original frame. The generic management decoder stores
    /// params as a JSON value, which loses duplicate keys such as two choices.
    pub(crate) fn parse(
        caller: &Caller,
        request: &crate::serve::WireRequest,
        body: &[u8],
    ) -> Result<Self, OpError> {
        #[derive(Deserialize)]
        struct Frame {
            method: String,
            params: Request,
        }
        let invalid = || invalid_params("Invalid restore review request.");
        phone_flows::operator(caller, &request.method)?;
        if !request.params.is_object() {
            return Err(invalid());
        }
        let Frame { method, params } = serde_json::from_slice(body).map_err(|_| invalid())?;
        let valid = match &params {
            Self::Status {} => method == "flow.restore_status",
            Self::Run { run } => method == "flow.restore_status" && !run.is_empty(),
            Self::Page { run, review_id, .. } => {
                method == "flow.restore_status" && !run.is_empty() && !review_id.is_empty()
            }
            Self::Submit { run, review_id, .. } => {
                method == "flow.restore_resume"
                    && request.params["choice"].is_string()
                    && !run.is_empty()
                    && !review_id.is_empty()
            }
        };
        (valid && method == request.method)
            .then_some(params)
            .ok_or_else(invalid)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const STATUS: &str = "flow.restore_status";
    const SUBMIT: &str = "flow.restore_resume";
    const YES: &str = r#"{"run":"r","review_id":"v","choice":"switch_back_on"}"#;
    const NO: &str = r#"{"run":"r","review_id":"v","choice":"keep_all_off"}"#;
    const PAGE: &str = r#"{"run":"r","review_id":"v","offset":0}"#;

    fn parse(caller: &Caller, method: &str, params: &str) -> Result<Request, OpError> {
        let body = format!(r#"{{"method":"{method}","params":{params}}}"#);
        Request::parse(
            caller,
            &serde_json::from_str(&body).unwrap(),
            body.as_bytes(),
        )
    }

    #[test]
    fn accepts_the_two_explicit_choices_and_three_status_reads() {
        for caller in [Caller::Operator, Caller::OperatorApp] {
            assert_eq!(parse(&caller, STATUS, "{}"), Ok(Request::Status {}));
            assert_eq!(
                parse(&caller, STATUS, r#"{"run":"r"}"#),
                Ok(Request::Run { run: "r".into() })
            );
            assert_eq!(
                parse(&caller, STATUS, PAGE),
                Ok(Request::Page {
                    run: "r".into(),
                    review_id: "v".into(),
                    offset: 0
                })
            );
            for (p, choice) in [(YES, Choice::SwitchBackOn), (NO, Choice::KeepAllOff)] {
                assert_eq!(
                    parse(&caller, SUBMIT, p),
                    Ok(Request::Submit {
                        run: "r".into(),
                        review_id: "v".into(),
                        choice
                    })
                );
            }
        }
    }

    #[test]
    fn rejects_other_callers_before_interpreting_their_choice() {
        for caller in [
            Caller::Core,
            Caller::Local,
            Caller::Other("unknown".into()),
            Caller::Module {
                module_id: "example".into(),
            },
            Caller::Agent {
                agent_id: "agent_a".into(),
                scope_ref: "head".into(),
                scope_kind: subc_protocol::scope::ScopeKind::Head,
            },
        ] {
            for (method, p) in [(STATUS, PAGE), (SUBMIT, YES), (SUBMIT, "null")] {
                assert_eq!(
                    parse(&caller, method, p).unwrap_err(),
                    phone_flows::operator(&caller, method).unwrap_err()
                );
            }
        }
    }

    #[test]
    fn a_read_cannot_submit_and_a_submission_has_no_default() {
        for (method, p) in [
            (STATUS, YES),
            (STATUS, NO),
            (SUBMIT, PAGE),
            (SUBMIT, "{}"),
            (STATUS, r#"{"run":"r","review_id":"v","offset":-1}"#),
            (
                SUBMIT,
                r#"{"run":"r","review_id":"v","choice":"switch_back_on","choice":"keep_all_off"}"#,
            ),
            (
                SUBMIT,
                r#"{"run":"r","run":"s","review_id":"v","choice":"switch_back_on"}"#,
            ),
            (
                SUBMIT,
                r#"{"run":"r","review_id":"v","choice":"switch_back_on","ids":["copy"]}"#,
            ),
            (SUBMIT, r#"{"run":"r","review_id":"v","choice":null}"#),
            (
                SUBMIT,
                r#"{"run":"r","review_id":"v","choice":{"switch_back_on":null}}"#,
            ),
            (
                SUBMIT,
                r#"{"run":"r","review_id":"","choice":"keep_all_off"}"#,
            ),
            (SUBMIT, r#"["r","v","switch_back_on"]"#),
            (STATUS, r#"{"run":""}"#),
            (STATUS, "[]"),
        ] {
            assert_eq!(
                parse(&Caller::Operator, method, p).unwrap_err(),
                invalid_params("Invalid restore review request.")
            );
        }
    }
}
