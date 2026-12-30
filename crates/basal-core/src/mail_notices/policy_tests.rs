use super::*;
use crate::mail_notices::{Assignment, Batch, Source};

const HALF_HOUR: i64 = 1_800_000;
const DAY: i64 = 86_400_000;

fn route() -> Assignment {
    Assignment {
        identity: AssignmentIdentity {
            assignment_id: "assignment-17".into(),
            agent_id: "agent-12".into(),
            source: Source::AppleMail,
            computer_id: "machine-ä".into(),
            module_id: "module-apple".into(),
        },
        revision: u64::MAX.into(),
        address: "Billing@example.invalid".into(),
    }
}

#[test]
fn batch_id_and_fingerprint_match_fixed_synthetic_vectors() {
    let route = route();
    let batch = Batch {
        position: "pos-42".into(),
        batch_ref: "ref-5".into(),
        checked_at_ms: 253_402_300_799_999,
        count: 9999,
    };
    let id = batch_id(
        &route.identity,
        BatchTuple {
            revision: route.revision,
            position: &batch.position,
            batch_ref: &batch.batch_ref,
        },
    );
    // Independent BLAKE3 vectors for domain bytes followed by length-prefixed UTF-8 fields.
    assert_eq!(
        id,
        "701ebdbef5df79b13fda67db5c1e09984266da30426519b1c947b63ff241272f"
    );
    let request = SubmitRequest::new(&id, &route, &batch, batch.checked_at_ms).unwrap();
    assert_eq!(
        submit_fingerprint(&request),
        "104ded717319ae90d4a59af84e4d038229a7602ea27a19c753638ab163045ed9"
    );
}

#[test]
fn length_framing_distinguishes_ambiguous_field_boundaries() {
    let route = route();
    let tuple = BatchTuple {
        revision: 7.into(),
        position: "a",
        batch_ref: "bc",
    };
    let id = batch_id(&route.identity, tuple);
    assert_ne!(
        id,
        batch_id(
            &route.identity,
            BatchTuple {
                position: "ab",
                batch_ref: "c",
                ..tuple
            }
        )
    );
    assert_ne!(
        id,
        batch_id(
            &route.identity,
            BatchTuple {
                revision: route.revision,
                ..tuple
            }
        )
    );

    let one = Batch {
        position: "a".into(),
        batch_ref: "bc".into(),
        count: 1,
        checked_at_ms: 23,
    };
    let twelve = Batch {
        count: 12,
        checked_at_ms: 3,
        ..one.clone()
    };
    let one = SubmitRequest::new(&id, &route, &one, 23).unwrap();
    let twelve = SubmitRequest::new(&id, &route, &twelve, 23).unwrap();
    assert_ne!(submit_fingerprint(&one), submit_fingerprint(&twelve));
}

fn debit(id: &str, time: i64) -> Debit {
    Debit {
        batch_id: id.into(),
        accepted_at_ms: time,
    }
}

#[test]
fn first_draw_is_immediate_and_half_hour_boundary_is_inclusive() {
    assert_eq!(eligible_at_ms(&[], 300), 300);
    let first = [debit("first", 300)];
    assert_eq!(eligible_at_ms(&first, 301), 300 + HALF_HOUR);
    assert_eq!(eligible_at_ms(&first, 300 + HALF_HOUR - 1), 300 + HALF_HOUR);
    assert_eq!(eligible_at_ms(&first, 300 + HALF_HOUR), 300 + HALF_HOUR);
    assert_eq!(
        eligible_at_ms(&first, 300 + HALF_HOUR + 1),
        300 + HALF_HOUR + 1
    );
}

#[test]
fn twentieth_debit_waits_until_rolling_window_expires() {
    let mut debits: Vec<_> = (0..19)
        .map(|i| debit(&format!("batch-{i}"), i * HALF_HOUR))
        .collect();
    let now = 19 * HALF_HOUR;
    assert_eq!(eligible_at_ms(&debits, now), now);
    record_acceptance(&mut debits, "twentieth", now, now).unwrap();
    assert_eq!(eligible_at_ms(&debits, now), DAY);
    assert_eq!(eligible_at_ms(&debits, DAY - 1), DAY);
    assert_eq!(eligible_at_ms(&debits, DAY), DAY);
    assert_eq!(eligible_at_ms(&debits, DAY + 1), DAY + 1);
}

#[test]
fn cooldown_can_extend_past_the_rolling_window() {
    let mut debits: Vec<_> = (0..19)
        .map(|i| debit(&format!("batch-{i}"), i * HALF_HOUR))
        .collect();
    let now = DAY - 1;
    record_acceptance(&mut debits, "twentieth", now, now).unwrap();
    assert_eq!(eligible_at_ms(&debits, now), now + HALF_HOUR);
    assert_eq!(eligible_at_ms(&debits, DAY), now + HALF_HOUR);
}

#[test]
fn debits_use_original_times_and_expire_even_on_replay() {
    let mut debits = Vec::new();
    record_acceptance(&mut debits, "first", 100, 800).unwrap();
    record_acceptance(&mut debits, "first", 700, 800).unwrap();
    assert_eq!(debits, vec![debit("first", 100)]);
    assert_eq!(eligible_at_ms(&debits, 800), 100 + HALF_HOUR);

    record_acceptance(&mut debits, "second", 10, 10 + DAY).unwrap();
    assert_eq!(debits, vec![debit("first", 100)]);
    prune_debits(&mut debits, 100 + DAY - 1);
    assert_eq!(debits, vec![debit("first", 100)]);
    prune_debits(&mut debits, 100 + DAY);
    record_acceptance(&mut debits, "first", 100, 100 + DAY + 1).unwrap();
    assert!(debits.is_empty());
}

#[test]
fn late_acceptance_only_retains_the_twenty_most_recent_debits() {
    let now = 220;
    let mut debits = Vec::new();
    for time in (1..=20).rev() {
        record_acceptance(&mut debits, &format!("batch-{time}"), time, now).unwrap();
    }
    record_acceptance(&mut debits, "late-receipt", 0, now).unwrap();
    assert_eq!(debits.len(), 20);
    assert!(!debits.iter().any(|debit| debit.batch_id == "late-receipt"));
    record_acceptance(&mut debits, "new", 220, now).unwrap();
    assert_eq!(debits.len(), 20);
    assert!(!debits.iter().any(|debit| debit.batch_id == "batch-1"));
    assert!(debits.contains(&debit("new", 220)));
}

#[test]
fn invalid_receipt_time_does_not_change_debits() {
    let mut debits = vec![debit("expired", 5)];
    assert_eq!(
        record_acceptance(&mut debits, "invalid", DAY + 300_001, DAY),
        Err(ValidationError::InvalidTime)
    );
    assert_eq!(debits, vec![debit("expired", 5)]);
    record_acceptance(&mut debits, "future-ok", DAY + 1, DAY).unwrap();
    assert!(debits.contains(&debit("future-ok", DAY + 1)));
}

#[test]
fn clock_rollback_caps_the_rate_recheck_without_rewriting_debits() {
    let mut debits: Vec<_> = (0..20)
        .map(|i| debit(&format!("batch-{i}"), i * HALF_HOUR + 100))
        .collect();
    let original = debits.clone();
    let now = HALF_HOUR;
    assert_eq!(eligible_at_ms(&debits, now), now + HALF_HOUR);
    assert_eq!(debits, original);
    prune_debits(&mut debits, now);
    assert_eq!(debits, original);
}

#[test]
fn rollback_clamps_each_memory_deadline_by_its_own_interval() {
    let before = 60 * HALF_HOUR;
    let after = HALF_HOUR;
    for interval in [5000, 10_000, 300_000, HALF_HOUR] {
        let mut deadline = Deadline::after(before, interval);
        assert_eq!(deadline.due_at_ms(before + 1), before + interval);
        assert_eq!(deadline.due_at_ms(after), after + interval);
        assert_eq!(deadline.due_at_ms(after + 1), after + interval);
    }
}

#[test]
fn backoff_escalates_to_cap_independently_and_reset_preserves_pending_wait() {
    let mut assignment = Backoff::default();
    let mut other_assignment = Backoff::default();
    let mut snapshot = Backoff::default();
    let mut now = 1_000;
    for delay in [
        5000, 10_000, 20_000, 40_000, 80_000, 160_000, 300_000, 300_000,
    ] {
        let due = now + delay;
        assert_eq!(assignment.back_off(now), due);
        assert_eq!(assignment.retry_at_ms(due - 1), Some(due));
        assert_eq!(assignment.retry_at_ms(due), None);
        now = due;
    }
    assert_eq!(snapshot.back_off(now), now + 5000);
    assert_eq!(other_assignment.back_off(now), now + 5000);
    assert_eq!(assignment.back_off(now), now + 300_000);
    assignment.reset_delay();
    assert_eq!(assignment.retry_at_ms(now), Some(now + 300_000));
    now += 300_000;
    assert_eq!(assignment.retry_at_ms(now), None);
    assert_eq!(assignment.back_off(now), now + 5000);
}

#[test]
fn backoff_uses_the_scheduled_delay_for_rollback_even_after_reset() {
    let mut backoff = Backoff::default();
    backoff.back_off(HALF_HOUR);
    backoff.back_off(HALF_HOUR + 5000);
    backoff.reset_delay();
    assert_eq!(backoff.retry_at_ms(200), Some(10_200));
    assert_eq!(backoff.retry_at_ms(201), Some(10_200));
}

#[test]
fn age_uses_original_time_with_inclusive_source_and_proof_bounds() {
    let origin = 400_000;
    let batch = BatchTime::CheckedAt(origin);
    assert_eq!(batch.source_expires_at_ms(), Some(origin + 30 * DAY));
    assert_eq!(batch.proof_expires_at_ms(), origin + 90 * DAY);
    assert_eq!(age(batch, origin - 300_001), Age::ClockBehind);
    assert_eq!(age(batch, origin - 300_000), Age::UnderThirtyDays);
    assert_eq!(age(batch, origin + 30 * DAY - 1), Age::UnderThirtyDays);
    assert_eq!(age(batch, origin + 30 * DAY), Age::BeforeProofBound);
    assert_eq!(age(batch, origin + 90 * DAY - 1), Age::BeforeProofBound);
    assert_eq!(age(batch, origin + 90 * DAY), Age::AtOrBeyondProofBound);
    assert_eq!(age(batch, origin + 91 * DAY), Age::AtOrBeyondProofBound);
}

#[test]
fn reconstructed_tuple_has_no_submit_window_and_sixty_day_proof_bound() {
    let observed = 500;
    let batch = BatchTime::FirstObservedAt(observed);
    assert_eq!(batch.source_expires_at_ms(), None);
    assert_eq!(age(batch, observed), Age::BeforeProofBound);
    assert_eq!(batch.proof_expires_at_ms(), observed + 60 * DAY);
    assert_eq!(age(batch, observed + 60 * DAY - 1), Age::BeforeProofBound);
    assert_eq!(age(batch, observed + 60 * DAY), Age::AtOrBeyondProofBound);
}
