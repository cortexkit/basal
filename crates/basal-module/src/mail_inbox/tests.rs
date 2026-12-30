use super::*;
use basal_core::mail_notices::{Assignment, AssignmentIdentity, Batch, Source};
use basal_host::catalog_snapshot::CatalogSnapshot;
use std::sync::Mutex;

type Expected = (&'static str, Value, Result<Value, WireError>);

struct Peer {
    enabled: bool,
    expected: Mutex<Option<Expected>>,
}

impl Transport for Peer {
    fn cached_catalog_snapshot(&self) -> Option<Arc<CatalogSnapshot>> {
        CatalogSnapshot::from_value(json!({"modules":[{
            "module_id":CORE_MODULE,"state":"running",
            "capabilities":{"provides":if self.enabled {vec!["mail-notices/v1"]} else {vec![]}}
        }]}))
        .ok()
    }

    fn catalog(&self) -> Result<Value, WireError> {
        panic!("no extra discovery call")
    }

    fn management(&self, _: &str, _: &str, _: Value) -> Result<Value, WireError> {
        panic!("unbounded call")
    }

    fn management_with_timeout(
        &self,
        module: &str,
        method: &str,
        params: Value,
        timeout: Duration,
    ) -> Result<Value, WireError> {
        assert_eq!(module, CORE_MODULE);
        assert_eq!(timeout, Duration::from_secs(5));
        let (op, body, result) = self
            .expected
            .lock()
            .unwrap()
            .take()
            .expect("unexpected call");
        assert_eq!(method, op);
        assert_eq!(params, body);
        result
    }

    fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
        panic!("not a Fonso tool")
    }
}

fn check<T>(
    method: &'static str,
    params: Value,
    result: Result<Value, WireError>,
    call: impl FnOnce(&mut MailInbox) -> T,
) -> T {
    let peer = Arc::new(Peer {
        enabled: true,
        expected: Mutex::new(Some((method, params, result))),
    });
    let answer = call(&mut MailInbox::new(peer.clone()));
    assert!(peer.expected.lock().unwrap().is_none());
    answer
}

fn submit(result: Result<Value, WireError>) -> Result<SubmitAnswer, Unavailable> {
    let assignment = Assignment {
        identity: AssignmentIdentity {
            assignment_id: "a".into(),
            agent_id: "agent-example".into(),
            computer_id: "local".into(),
            source: Source::Gmail,
            module_id: "plexus".into(),
        },
        address: "billing@example.com".into(),
        revision: 7.into(),
    };
    let batch = Batch {
        count: 9999,
        checked_at_ms: 100,
        position: "never-forwarded".into(),
        batch_ref: "r".repeat(256),
    };
    let request = SubmitRequest::new("b", &assignment, &batch, 100).unwrap();
    check(
        "mail_notice.submit",
        json!({"assignment_id":"a","batch_id":"b","source":"gmail","address":"billing@example.com",
            "revision":"7","count":9999,"checked_at_ms":100,"reference":"r".repeat(256)}),
        result,
        |inbox| inbox.submit(request),
    )
}

#[test]
fn acceptance_is_not_delivery_and_a_lost_reply_is_not_a_refusal() {
    for replayed in [false, true] {
        let result = json!({"state":"accepted","accepted_at_ms":123,"replayed":replayed});
        assert!(matches!(submit(Ok(result)), Ok(SubmitAnswer::Accepted {
            accepted_at_ms: 123, replayed: seen
        }) if seen == replayed));
    }
    assert!(matches!(
        submit(Ok(json!({"state":"earlier_waiting","batch_id":"other"}))),
        Ok(SubmitAnswer::EarlierWaiting { batch_id }) if batch_id == "other"
    ));
    assert!(matches!(
        submit(Ok(json!({"state":"assignment_not_current"}))),
        Ok(SubmitAnswer::AssignmentNotCurrent)
    ));
    assert!(matches!(
        submit(Ok(json!({"state":"closed"}))),
        Ok(SubmitAnswer::Closed)
    ));
    assert!(matches!(
        submit(Err(WireError::RefusedDetails {
            code: "assignments_unknown".into(),
            message: "no list".into(),
            detail: json!({"retryable":true})
        })),
        Ok(SubmitAnswer::AssignmentsUnknown)
    ));
    assert!(matches!(
        submit(Err(WireError::Refused {
            code: "batch_conflict".into(),
            message: "mismatch".into()
        })),
        Ok(SubmitAnswer::BatchConflict)
    ));
    for result in [
        Err(WireError::TimedOut("no reply".into())),
        Err(WireError::Refused {
            code: "store_unavailable".into(),
            message: "retry".into(),
        }),
        Ok(json!({"state":"accepted","accepted_at_ms":0})),
        Ok(json!({"state":"accepted","accepted_at_ms":-1,"replayed":false})),
        Ok(json!({"state":"closed","replayed":false})),
        Ok(json!({"state":"earlier_waiting","batch_id":""})),
    ] {
        assert!(submit(result).is_err());
    }
}

#[test]
fn receipt_states_survive_both_operations_but_only_read_can_report_unknown() {
    let key = json!({"batch_id":"b"});
    for (state, delivery) in [
        ("waiting", Delivery::Waiting),
        ("delivered", Delivery::Delivered),
        ("withdrawn", Delivery::Withdrawn),
    ] {
        let reply = Ok(json!({"state":state,"accepted_at_ms":100}));
        let read = check("mail_notice.read", key.clone(), reply.clone(), |i| {
            i.read("b")
        });
        let close = check("mail_notice.close", key.clone(), reply, |i| i.close("b"));
        let expected = Receipt {
            delivery,
            accepted_at_ms: 100,
        };
        assert!(matches!(read, Ok(ReadAnswer::Receipt(r)) if r == expected));
        assert!(matches!(close, Ok(CloseAnswer::Receipt(r)) if r == expected));
    }
    let unknown = Ok(json!({"state":"unknown"}));
    assert!(matches!(
        check("mail_notice.read", key.clone(), unknown.clone(), |i| i
            .read("b")),
        Ok(ReadAnswer::Unknown)
    ));
    assert!(check("mail_notice.close", key.clone(), unknown, |i| i.close("b")).is_err());
    for invalid in [
        json!({"state":"closed","accepted_at_ms":1}),
        json!({"state":"waiting"}),
        json!({"state":"delivered","accepted_at_ms":-1}),
    ] {
        assert!(
            check("mail_notice.read", key.clone(), Ok(invalid), |i| i
                .read("b"))
            .is_err()
        );
    }
}

#[test]
fn withdrawal_requires_confirmation_even_when_nothing_was_waiting() {
    for response in [
        json!({"withdrawn":true}),
        json!({"withdrawn":false}),
        json!({}),
        json!([true]),
    ] {
        let valid = response["withdrawn"].is_boolean();
        let result = check(
            "mail_notice.withdraw",
            json!({"assignment_id":"a","revision":"7"}),
            Ok(response),
            |i| {
                i.withdraw(WithdrawRequest {
                    assignment_id: "a",
                    revision: 7.into(),
                })
            },
        );
        assert_eq!(result.is_ok(), valid);
    }
    let mut inbox = MailInbox::new(Arc::new(Peer {
        enabled: false,
        expected: Mutex::new(None),
    }));
    assert!(inbox.read("b").is_err());
    assert!(inbox.close("b").is_err());
}

#[test]
fn recorded_notice_lifecycle_keeps_withdrawn_distinct_from_never_submitted() {
    let rows: [Value; 6] = serde_json::from_str(include_str!("lifecycle.json")).unwrap();
    let replay = |index: usize, method: &'static str| {
        let row = &rows[index];
        let params = row["request"]["params"].clone();
        assert_eq!(row["request"]["method"], method);
        let reply = &row["reply"];
        let answer = match (reply.get("error"), reply.get("result")) {
            (Some(error), None) => Err(WireError::RefusedDetails {
                code: error["code"].as_str().unwrap().into(),
                message: error["message"].as_str().unwrap().into(),
                detail: error["detail"].clone(),
            }),
            (None, Some(body)) => Ok(body.clone()),
            _ => panic!("expected one result or refusal frame"),
        };
        MailInbox::new(Arc::new(Peer {
            enabled: true,
            expected: Mutex::new(Some((method, params, answer))),
        }))
    };
    let assignment = Assignment {
        identity: AssignmentIdentity {
            assignment_id: "assigned".into(),
            agent_id: "agent-example".into(),
            computer_id: "local".into(),
            source: Source::Gmail,
            module_id: "plexus".into(),
        },
        address: "billing@example.com".into(),
        revision: 12.into(),
    };
    let batch = Batch {
        count: 3,
        checked_at_ms: 100,
        position: "local-only".into(),
        batch_ref: "ref-3".into(),
    };
    let request = || SubmitRequest::new("batch-1", &assignment, &batch, 100).unwrap();
    assert!(matches!(
        replay(0, "mail_notice.submit").submit(request()),
        Ok(SubmitAnswer::AssignmentsUnknown)
    ));
    assert!(matches!(
        replay(1, "mail_notice.submit").submit(request()),
        Ok(SubmitAnswer::Accepted {
            accepted_at_ms: 101,
            replayed: false
        })
    ));
    assert!(matches!(
        replay(2, "mail_notice.read").read("batch-1"),
        Ok(ReadAnswer::Receipt(Receipt {
            accepted_at_ms: 101,
            delivery: Delivery::Waiting
        }))
    ));
    replay(3, "mail_notice.withdraw")
        .withdraw(WithdrawRequest {
            assignment_id: "assigned",
            revision: 12.into(),
        })
        .unwrap();
    assert!(matches!(
        replay(4, "mail_notice.close").close("batch-1"),
        Ok(CloseAnswer::Receipt(Receipt {
            accepted_at_ms: 101,
            delivery: Delivery::Withdrawn
        }))
    ));
    assert!(matches!(
        replay(5, "mail_notice.close").close("never-submitted"),
        Ok(CloseAnswer::Closed)
    ));
}
