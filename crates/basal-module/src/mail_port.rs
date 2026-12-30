//! Private service bridge for the typed mail notice driver.

use basal_core::mail_notices::{self as notices, Port, Unavailable};
use basal_host::mail_registry::{self, batch};
use basal_host::transport::Transport;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

const CALL_BUDGET: Duration = Duration::from_secs(5);
pub(crate) const REGISTRY_CAPABILITY: &str = "mail-assignments/v1";

/// Agent Coordination inbox calls, independent of how the inbox is reached.
pub trait Inbox {
    fn submit(
        &mut self,
        request: notices::SubmitRequest<'_>,
    ) -> Result<notices::SubmitAnswer, Unavailable>;
    fn read(&mut self, batch_id: &str) -> Result<notices::ReadAnswer, Unavailable>;
    fn close(&mut self, batch_id: &str) -> Result<notices::CloseAnswer, Unavailable>;
    fn withdraw(
        &mut self,
        request: notices::WithdrawRequest<'_>,
    ) -> Result<notices::WithdrawDone, Unavailable>;
}

pub struct MailPort<I: Inbox> {
    transport: Arc<dyn Transport>,
    local_computer_id: String,
    inbox: I,
    // None means there is no authority to say an assignment was removed.
    assignments: Option<HashMap<String, mail_registry::Assignment>>,
}

impl<I: Inbox> MailPort<I> {
    /// `local_computer_id` is the machine ID from the local daemon's HELLO.
    pub fn new(transport: Arc<dyn Transport>, local_computer_id: String, inbox: I) -> Self {
        Self {
            transport,
            local_computer_id,
            inbox,
            assignments: None,
        }
    }

    /// `None` means the registry has not supplied a current assignment list.
    pub(crate) fn hint_matches(&self, assignment_id: &str, module_id: &str) -> Option<bool> {
        self.assignments.as_ref().map(|rows| {
            rows.get(assignment_id)
                .is_some_and(|row| row.source.module_id() == module_id)
        })
    }
}

impl<I: Inbox> Port for MailPort<I> {
    fn active_snapshot(&mut self) -> Result<notices::SnapshotAnswer, Unavailable> {
        self.assignments = None;
        let deadline = Instant::now() + CALL_BUDGET;
        if !self
            .transport
            .cached_catalog_snapshot()
            .is_some_and(|catalog| {
                catalog.module("entorhinal").is_some_and(|module| {
                    module.registration().is_some() && module.provides(REGISTRY_CAPABILITY)
                })
            })
        {
            return Err(Unavailable);
        }

        let host =
            match mail_registry::active(self.transport.as_ref(), &self.local_computer_id, deadline)
            {
                Ok(snapshot) => snapshot,
                Err(mail_registry::Unavailable::NotCurrent) => {
                    return Ok(notices::SnapshotAnswer::Stale);
                }
                Err(
                    mail_registry::Unavailable::Transport
                    | mail_registry::Unavailable::Invalid
                    | mail_registry::Unavailable::Incomplete,
                ) => {
                    return Err(Unavailable);
                }
            };
        let snapshot = notices::ActiveSnapshot {
            version: notices::SnapshotVersion {
                log_position: host.log_position,
                residence_revision: host.residence_revision,
            },
            assignments: host.assignments.iter().map(to_core).collect(),
        };
        if let Err(error) = snapshot.validate(&self.local_computer_id) {
            return Ok(notices::SnapshotAnswer::Invalid(error));
        }
        self.assignments = Some(
            host.assignments
                .into_iter()
                .map(|row| (row.assignment_id.clone(), row))
                .collect(),
        );
        Ok(notices::SnapshotAnswer::Current(snapshot))
    }

    fn next_batch(
        &mut self,
        request: notices::SourceRequest<'_>,
    ) -> Result<notices::SourceAnswer, Unavailable> {
        let deadline = Instant::now() + CALL_BUDGET;
        let assignments = self.assignments.as_ref().ok_or(Unavailable)?;
        let Some(route) = current_route(assignments, request.assignment()) else {
            return Ok(notices::SourceAnswer::StaleRevision);
        };
        let request = match request.operation() {
            notices::SourceOperation::Read {
                accepted_position,
                discard_batch_ref,
            } => batch::Request::FromPosition {
                accepted_position,
                discard_batch_ref,
            },
            notices::SourceOperation::SettlePrevious { tuple, disposition } => {
                batch::Request::SettlePrevious {
                    revision: tuple.revision.into(),
                    position: tuple.position,
                    batch_ref: tuple.batch_ref,
                    disposition: match disposition {
                        notices::Disposition::Accepted => batch::Disposition::Accepted,
                        notices::Disposition::Discard => batch::Disposition::Discard,
                    },
                }
            }
        };
        let answer = match batch::next_batch(self.transport.as_ref(), route, &request, deadline) {
            Ok(batch::Outcome::Batch {
                position,
                batch_ref,
                count,
                checked_at_ms,
            }) => notices::SourceAnswer::Batch(notices::Batch {
                position,
                batch_ref,
                count,
                checked_at_ms: i64::try_from(checked_at_ms).map_err(|_| Unavailable)?,
            }),
            Ok(batch::Outcome::Nothing { position, more }) => {
                notices::SourceAnswer::Nothing { position, more }
            }
            Ok(batch::Outcome::Wait) => notices::SourceAnswer::NotNow,
            Ok(batch::Outcome::Changed {
                revision,
                position,
                batch_ref,
            }) => notices::SourceAnswer::BatchChanged(notices::BatchChanged {
                previous_revision: (revision < route.revision).then_some(revision.into()),
                position,
                batch_ref,
            }),
            Ok(batch::Outcome::PositionReset) => notices::SourceAnswer::PositionReset,
            Err(batch::Error::AssignmentNotCurrent) => notices::SourceAnswer::StaleRevision,
            Err(batch::Error::SettlementRefused) => notices::SourceAnswer::SettlementRefused,
            Err(
                batch::Error::InvalidRequest
                | batch::Error::Unavailable
                | batch::Error::Refused
                | batch::Error::InvalidReply,
            ) => {
                return Err(Unavailable);
            }
        };
        Ok(answer)
    }

    fn submit(
        &mut self,
        request: notices::SubmitRequest<'_>,
    ) -> Result<notices::SubmitAnswer, Unavailable> {
        let Some(assignments) = &self.assignments else {
            return Ok(notices::SubmitAnswer::AssignmentsUnknown);
        };
        if current_route(assignments, request.assignment()).is_none() {
            return Ok(notices::SubmitAnswer::AssignmentNotCurrent);
        }
        self.inbox.submit(request)
    }

    fn read(&mut self, batch_id: &str) -> Result<notices::ReadAnswer, Unavailable> {
        self.inbox.read(batch_id)
    }

    fn close(&mut self, batch_id: &str) -> Result<notices::CloseAnswer, Unavailable> {
        self.inbox.close(batch_id)
    }

    fn withdraw(
        &mut self,
        request: notices::WithdrawRequest<'_>,
    ) -> Result<notices::WithdrawDone, Unavailable> {
        self.inbox.withdraw(request)
    }
}

fn to_core(row: &mail_registry::Assignment) -> notices::Assignment {
    notices::Assignment {
        identity: notices::AssignmentIdentity {
            assignment_id: row.assignment_id.clone(),
            agent_id: row.agent_id.clone(),
            source: to_core_source(row.source),
            computer_id: row.computer_id.clone(),
            // The registry has already checked the private wire module against the source.
            module_id: row.source.module_id().into(),
        },
        revision: row.revision.into(),
        address: row.address.clone(),
    }
}

fn to_core_source(source: mail_registry::Source) -> notices::Source {
    match source {
        mail_registry::Source::Gmail => notices::Source::Gmail,
        mail_registry::Source::AppleMail => notices::Source::AppleMail,
    }
}

fn current_route<'a>(
    assignments: &'a HashMap<String, mail_registry::Assignment>,
    request: &notices::Assignment,
) -> Option<&'a mail_registry::Assignment> {
    let identity = &request.identity;
    assignments.get(&identity.assignment_id).filter(|row| {
        identity.agent_id == row.agent_id
            && identity.source == to_core_source(row.source)
            && identity.computer_id == row.computer_id
            && identity.module_id == row.source.module_id()
            && request.revision == row.revision.into()
            && request.address == row.address
    })
}

#[cfg(test)]
mod tests;
