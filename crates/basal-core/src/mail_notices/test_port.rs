use super::*;

pub(super) enum Call<'a> {
    Snapshot(Result<SnapshotAnswer, Unavailable>),
    Source(
        &'a Assignment,
        SourceOperation<'a>,
        Result<SourceAnswer, Unavailable>,
    ),
    Submit(
        &'a Assignment,
        &'a str,
        &'a Batch,
        Result<SubmitAnswer, Unavailable>,
    ),
    Read(&'a str, Result<ReadAnswer, Unavailable>),
    Close(&'a str, Result<CloseAnswer, Unavailable>),
    Withdraw(&'a str, Revision, Result<WithdrawDone, Unavailable>),
}

impl<'a> Call<'a> {
    pub(super) fn snapshot(route: &Assignment) -> Self {
        Self::Snapshot(Ok(SnapshotAnswer::Current(ActiveSnapshot {
            version: SnapshotVersion {
                log_position: 1,
                residence_revision: 1,
            },
            assignments: vec![route.clone()],
        })))
    }

    pub(super) fn source(
        route: &'a Assignment,
        position: Option<&'a str>,
        discard: Option<&'a str>,
        answer: Result<SourceAnswer, Unavailable>,
    ) -> Self {
        Self::Source(
            route,
            SourceOperation::Read {
                accepted_position: position,
                discard_batch_ref: discard,
            },
            answer,
        )
    }

    pub(super) fn settle(
        route: &'a Assignment,
        tuple: BatchTuple<'a>,
        disposition: Disposition,
        answer: Result<SourceAnswer, Unavailable>,
    ) -> Self {
        Self::Source(
            route,
            SourceOperation::SettlePrevious { tuple, disposition },
            answer,
        )
    }
}

struct Script<'a>(Option<Call<'a>>);

impl<'a> Script<'a> {
    fn take(&mut self, actual: &str) -> Call<'a> {
        self.0
            .take()
            .unwrap_or_else(|| panic!("unexpected {actual}"))
    }
}

impl Port for Script<'_> {
    fn active_snapshot(&mut self) -> Result<SnapshotAnswer, Unavailable> {
        let Call::Snapshot(answer) = self.take("snapshot") else {
            panic!("expected a different operation, got snapshot");
        };
        answer
    }

    fn next_batch(&mut self, request: SourceRequest<'_>) -> Result<SourceAnswer, Unavailable> {
        let Call::Source(route, operation, answer) = self.take("source read") else {
            panic!("expected a different operation, got source read");
        };
        assert!(request.assignment() == route, "source route mismatch");
        assert_eq!(request.operation(), operation);
        answer
    }

    fn submit(&mut self, request: SubmitRequest<'_>) -> Result<SubmitAnswer, Unavailable> {
        let Call::Submit(route, id, batch, answer) = self.take("submit") else {
            panic!("expected a different operation, got submit");
        };
        assert!(request.assignment() == route, "submit route mismatch");
        assert_eq!(request.batch_id(), id);
        assert_eq!(request.count(), batch.count);
        assert_eq!(request.checked_at_ms(), batch.checked_at_ms);
        assert_eq!(request.reference(), batch.batch_ref);
        answer
    }

    fn read(&mut self, batch_id: &str) -> Result<ReadAnswer, Unavailable> {
        let Call::Read(id, answer) = self.take("receipt read") else {
            panic!("expected a different operation, got receipt read");
        };
        assert_eq!(batch_id, id);
        answer
    }

    fn close(&mut self, batch_id: &str) -> Result<CloseAnswer, Unavailable> {
        let Call::Close(id, answer) = self.take("close") else {
            panic!("expected a different operation, got close");
        };
        assert_eq!(batch_id, id);
        answer
    }

    fn withdraw(&mut self, request: WithdrawRequest<'_>) -> Result<WithdrawDone, Unavailable> {
        let Call::Withdraw(id, revision, answer) = self.take("withdrawal") else {
            panic!("expected a different operation, got withdrawal");
        };
        assert_eq!(request.assignment_id, id);
        assert_eq!(request.revision, revision);
        answer
    }
}

#[track_caller]
pub(super) fn step<'a>(
    driver: &mut Driver<'_>,
    now: i64,
    call: impl Into<Option<Call<'a>>>,
    due: impl Into<Option<i64>>,
) -> Vec<AssignmentReport> {
    let mut script = Script(call.into());
    let step = driver.step(&mut script, now);
    assert!(script.0.is_none(), "expected a port call at {now}");
    assert_eq!(step.next_due_ms, due.into(), "deadline at {now}");
    step.reports
}
