use super::*;

fn assignment(id: &str, address: &str) -> Assignment {
    Assignment {
        identity: AssignmentIdentity {
            assignment_id: id.into(),
            agent_id: "agent".into(),
            source: Source::Gmail,
            computer_id: "local-computer".into(),
            module_id: "mail-provider".into(),
        },
        revision: 10.into(),
        address: address.into(),
    }
}

fn snapshot(assignments: Vec<Assignment>) -> ActiveSnapshot {
    ActiveSnapshot {
        version: SnapshotVersion {
            log_position: 17,
            residence_revision: 71,
        },
        assignments,
    }
}

#[test]
fn ids_are_bounded_by_utf8_bytes_and_reject_controls() {
    assert!(valid_id("x"));
    assert!(valid_id(&"é".repeat(128)));
    for bad in [
        "",
        "\0",
        "two\nlines",
        "a\u{0085}b",
        "\u{007f}",
        &"é".repeat(129),
    ] {
        assert!(!valid_id(bad), "{bad:?}");
    }
}

#[test]
fn address_and_source_tokens_have_distinct_ascii_limits() {
    assert!(valid_address("!"));
    assert!(valid_address(&"~".repeat(100)));
    for bad in ["", "a b", "a\tb", "máil", "\u{007f}", &"x".repeat(101)] {
        assert!(!valid_address(bad), "{bad:?}");
    }
    assert!(valid_opaque(" "));
    assert!(valid_opaque(&"~".repeat(256)));
    for bad in ["", "a\tb", "máil", "\u{007f}", &"x".repeat(257)] {
        assert!(!valid_opaque(bad), "{bad:?}");
    }
}

#[test]
fn revision_is_exact_decimal_text_with_numeric_comparison() {
    for canonical in ["0", "1", "10", "18446744073709551615"] {
        assert_eq!(
            canonical.parse::<Revision>().unwrap().to_string(),
            canonical
        );
    }
    assert!("10".parse::<Revision>().unwrap() > "9".parse::<Revision>().unwrap());
    for bad in [
        "",
        "00",
        "01",
        "+1",
        "-1",
        " 1",
        "1 ",
        "1e4",
        "١",
        "18446744073709551616",
    ] {
        assert_eq!(
            bad.parse::<Revision>(),
            Err(ValidationError::InvalidRevision)
        );
    }
}

#[test]
fn only_contract_sources_are_representable_in_current_snapshots() {
    assert_eq!("gmail".parse(), Ok(Source::Gmail));
    assert_eq!("apple_mail".parse(), Ok(Source::AppleMail));
    for bad in ["", "Gmail", "apple-mail", "gmail ", "outlook"] {
        assert_eq!(bad.parse::<Source>(), Err(ValidationError::InvalidSource));
    }
}

#[test]
fn snapshot_validation_refuses_the_whole_list_on_each_violation() {
    let first = assignment("first", "Billing@example.invalid");
    let mut second = assignment("second", "b.illing@example.invalid");
    assert_eq!(
        snapshot(vec![first.clone(), second.clone()]).validate("local-computer"),
        Ok(())
    );
    let invalid_rows = [
        (
            Assignment {
                address: "x".repeat(101),
                ..second.clone()
            },
            ValidationError::InvalidAddress,
        ),
        (
            Assignment {
                address: "billing@EXAMPLE.invalid".into(),
                ..second.clone()
            },
            ValidationError::DuplicateAddress,
        ),
        (
            assignment("first", "other@example.invalid"),
            ValidationError::DuplicateAssignment,
        ),
    ];
    for (invalid, reason) in invalid_rows {
        assert_eq!(
            snapshot(vec![first.clone(), invalid]).validate("local-computer"),
            Err(reason)
        );
    }
    second.identity.computer_id = "other-computer".into();
    assert_eq!(
        snapshot(vec![first, second]).validate("local-computer"),
        Err(ValidationError::WrongComputer)
    );
}

#[test]
fn every_identity_field_is_validated_on_snapshot_input() {
    let row = assignment("id", "info@example.invalid");
    let invalid = [
        (
            AssignmentIdentity {
                assignment_id: String::new(),
                ..row.identity.clone()
            },
            ValidationError::InvalidAssignmentId,
        ),
        (
            AssignmentIdentity {
                agent_id: "some\nagent".into(),
                ..row.identity.clone()
            },
            ValidationError::InvalidAgentId,
        ),
        (
            AssignmentIdentity {
                computer_id: "x".repeat(257),
                ..row.identity.clone()
            },
            ValidationError::InvalidComputerId,
        ),
        (
            AssignmentIdentity {
                module_id: "x\0".into(),
                ..row.identity.clone()
            },
            ValidationError::InvalidModuleId,
        ),
    ];
    for (identity, reason) in invalid {
        assert_eq!(
            snapshot(vec![Assignment {
                identity,
                ..row.clone()
            }])
            .validate("local-computer"),
            Err(reason)
        );
    }
}

#[test]
fn source_operations_keep_the_current_and_settled_revisions_separate() {
    let route = assignment("id", "info@example.invalid");
    let read = SourceRequest::read(&route, Some("safe"), Some("discard-me")).unwrap();
    assert_eq!(read.assignment().revision, 10.into());
    assert_eq!(
        read.operation(),
        SourceOperation::Read {
            accepted_position: Some("safe"),
            discard_batch_ref: Some("discard-me")
        }
    );
    let read_null = SourceRequest::read(&route, None, None).unwrap();
    assert_eq!(
        read_null.operation(),
        SourceOperation::Read {
            accepted_position: None,
            discard_batch_ref: None
        }
    );

    let tuple = BatchTuple {
        revision: 9.into(),
        position: "pending",
        batch_ref: "old-ref",
    };
    for disposition in [Disposition::Accepted, Disposition::Discard] {
        let settle = SourceRequest::settle_previous(&route, tuple, disposition).unwrap();
        assert_eq!(settle.assignment().revision, 10.into());
        assert_eq!(
            settle.operation(),
            SourceOperation::SettlePrevious { tuple, disposition }
        );
    }
    for revision in [10.into(), 11.into()] {
        assert!(matches!(
            SourceRequest::settle_previous(
                &route,
                BatchTuple { revision, ..tuple },
                Disposition::Discard
            ),
            Err(ValidationError::InvalidRevision)
        ));
    }
    assert!(matches!(
        SourceRequest::read(&route, Some("\n"), None),
        Err(ValidationError::InvalidPosition)
    ));
    assert!(matches!(
        SourceRequest::read(&route, None, Some("")),
        Err(ValidationError::InvalidBatchRef)
    ));
}

#[test]
fn changed_batch_has_only_an_optional_older_revision_and_the_exact_tuple() {
    let mut changed = BatchChanged {
        previous_revision: None,
        position: "pos".into(),
        batch_ref: "ref".into(),
    };
    let current = 10.into();
    let tuple = BatchTuple {
        revision: current,
        position: "pos",
        batch_ref: "ref",
    };
    assert_eq!(changed.tuple(current), Ok(tuple));
    changed.previous_revision = Some(9.into());
    assert_eq!(
        changed.tuple(current),
        Ok(BatchTuple {
            revision: 9.into(),
            ..tuple
        })
    );
    for revision in [10.into(), 11.into()] {
        changed.previous_revision = Some(revision);
        assert_eq!(
            changed.tuple(current),
            Err(ValidationError::InvalidRevision)
        );
    }
}

#[test]
fn incoming_batch_and_outgoing_submit_reject_out_of_range_counts() {
    let route = assignment("id", "info@example.invalid");
    let mut batch = Batch {
        position: "pos".into(),
        batch_ref: "ref".into(),
        count: 0,
        checked_at_ms: 10,
    };
    for count in [1, 9999] {
        batch.count = count;
        assert_eq!(batch.validate(10), Ok(()));
        assert_eq!(
            SubmitRequest::new("batch-id", &route, &batch, 10)
                .unwrap()
                .count(),
            count
        );
    }
    for count in [0, 10000, u32::MAX] {
        batch.count = count;
        assert_eq!(batch.validate(10), Err(ValidationError::InvalidCount));
        assert!(matches!(
            SubmitRequest::new("batch-id", &route, &batch, 10),
            Err(ValidationError::InvalidCount)
        ));
    }
}

#[test]
fn frozen_batch_ref_and_position_are_not_truncated() {
    let mut batch = Batch {
        position: "p".repeat(256),
        batch_ref: "r".repeat(256),
        count: 1,
        checked_at_ms: 0,
    };
    assert_eq!(batch.validate(0), Ok(()));
    batch.position.push('p');
    assert_eq!(batch.validate(0), Err(ValidationError::InvalidPosition));
    batch.position.pop();
    batch.batch_ref.push('r');
    assert_eq!(batch.validate(0), Err(ValidationError::InvalidBatchRef));
}

#[test]
fn utc_range_and_future_time_tolerance_are_inclusive() {
    let mut batch = Batch {
        position: "pos".into(),
        batch_ref: "ref".into(),
        count: 1,
        checked_at_ms: 0,
    };
    for (time, now) in [
        (0, 0),
        (253_402_300_799_999, 253_402_300_799_998),
        (1, 0),
        (300_000, 0),
    ] {
        batch.checked_at_ms = time;
        assert!(valid_time(time, now));
        assert_eq!(batch.validate(now), Ok(()));
    }
    for (time, now) in [
        (-1, 0),
        (253_402_300_800_000, 253_402_300_799_999),
        (300_001, 0),
    ] {
        batch.checked_at_ms = time;
        assert!(!valid_time(time, now));
        assert_eq!(batch.validate(now), Err(ValidationError::InvalidTime));
    }
}
