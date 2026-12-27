use std::collections::{BTreeMap, BTreeSet};

use serde_json::{Value, json};

use super::review::{Evidence, PageError, Review};
use super::{Counts, OldRowsThrough, Reminder, ReminderOutcome::*, Summary};
use crate::CoreError;

mod vectors;

const RUN: &str = "restore-run";

fn summary(held: &[&str], reminders: Vec<Reminder>) -> Summary {
    Summary {
        version: 1,
        run_id: RUN.into(),
        this_computer: true,
        restored_at_ms: 100,
        read_at_ms: 200,
        replacement_checks_pending: false,
        counts: Counts {
            flows_held: held.len(),
            ..Counts::default()
        },
        held_flow_ids: held.iter().map(|id| (*id).into()).collect(),
        reminders,
        old_rows_through: OldRowsThrough::default(),
        restored_programs_count: 0,
        restored_programs_digest: "program-set".into(),
    }
}

fn reminder(
    flow_id: &str,
    trigger_id: &str,
    due_ms: i64,
    outcome: super::ReminderOutcome,
) -> Reminder {
    Reminder {
        flow_id: flow_id.into(),
        trigger_id: trigger_id.into(),
        due_ms,
        outcome,
        agent_id: None,
        note: None,
    }
}

fn evidence(held: &[(&str, bool)]) -> BTreeMap<String, Evidence> {
    held.iter()
        .map(|&(id, eligible)| {
            (
                id.into(),
                Evidence {
                    identity_digest: [42; 32],
                    eligible,
                },
            )
        })
        .collect()
}

fn page(review: &Review, offset: usize) -> Value {
    review.page(RUN, review.review_id(), offset).unwrap()
}

#[test]
fn review_shapes_preserve_pinned_occurrences_and_omit_unknown_fields() {
    const NOTE: &str = "  Pinned\nolder note 🧭  ";
    let old = Reminder {
        agent_id: Some("pinned-agent".into()),
        note: Some(NOTE.into()),
        ..reminder("reminder", "trigger-a", 90, StartedUnknown)
    };
    assert!(!format!("{old:?}").contains("Pinned"));
    let newer = Reminder {
        note: Some("Superseding note".into()),
        ..reminder("reminder", "trigger-b", 90, NotStarted)
    };
    let saved = summary(
        &["ordinary", "reminder", "ineligible"],
        vec![
            reminder("not-held", "trigger-c", 91, StartedUnknown),
            newer,
            reminder("another", "trigger-c", 90, NotStarted),
            old,
        ],
    );
    assert!(!format!("{saved:?}").contains("Pinned"));
    let review = Review::new(
        &saved,
        110,
        &evidence(&[
            ("reminder", true),
            ("ordinary", true),
            ("ineligible", false),
        ]),
    )
    .unwrap();
    let id = review.review_id();
    let status = json!({"run": RUN, "review_id": id, "count": 1, "missed": 4});
    assert_eq!(review.status(), json!({"restore": status}));
    assert_eq!(
        page(&review, 0),
        json!({
            "restore": status,
            "reminders": [
                {"flow_id": "another", "at_ms": 90, "outcome": "not_started"},
                {"flow_id": "reminder", "agent_id": "pinned-agent", "note": NOTE,
                 "title": "Pinned older note 🧭", "at_ms": 90, "outcome": "started_unknown"},
                {"flow_id": "reminder", "note": "Superseding note", "title": "Superseding note",
                 "at_ms": 90, "outcome": "not_started"},
                {"flow_id": "not-held", "at_ms": 91, "outcome": "started_unknown"},
            ],
            "next_offset": null,
        }),
    );
    for (id, cause) in [
        ("ordinary", None),
        ("reminder", Some("restore_reminder_missed")),
        ("ineligible", Some("restore_not_verified")),
    ] {
        let mut expected =
            json!({"run": RUN, "review_id": review.review_id(), "would_resume": cause.is_none()});
        if let Some(code) = cause {
            expected["causes"] = json!([{"code": code, "group": "other"}]);
        }
        assert_eq!(review.row(id), Some(expected));
    }
    assert_eq!(review.row("not-held"), None);
    assert_eq!(review.row("unknown"), None);
    assert_eq!(
        review.would_resume(),
        &BTreeSet::from(["ordinary".to_owned()])
    );
}

#[test]
fn review_stales_equal_count_choices_and_hidden_inputs() {
    let saved = summary(&["a", "b"], vec![reminder("a", "future", 900, Upcoming)]);
    let choices = evidence(&[("a", true), ("b", false)]);
    let first = Review::new(&saved, 100, &choices).unwrap();
    let swapped = evidence(&[("b", true), ("a", false)]);
    let mut changed_digest = choices.clone();
    changed_digest.get_mut("b").unwrap().identity_digest[0] = 4;
    let mut changed_summary = saved.clone();
    changed_summary.old_rows_through.outbox += 1;
    let mut changed_note = saved.clone();
    changed_note.reminders[0].note = Some("not shown before due".into());

    for (input, evidence) in [
        (&saved, &swapped),
        (&saved, &changed_digest),
        (&changed_summary, &choices),
        (&changed_note, &choices),
    ] {
        let changed = Review::new(input, 100, evidence).unwrap();
        assert_eq!(changed.status()["restore"]["count"], 1);
        assert_eq!(changed.status()["restore"]["missed"], 0);
        assert_ne!(changed.review_id(), first.review_id());
        assert_eq!(
            changed.page(RUN, first.review_id(), 0),
            Err(PageError::Stale)
        );
    }
    let reentered = evidence(&[("b", false), ("a", true)]);
    assert_eq!(
        Review::new(&saved, 100, &reentered).unwrap().review_id(),
        first.review_id()
    );
}

#[test]
fn review_uses_due_boundaries_and_restore_time_floor_without_ticking() {
    let saved = summary(
        &["saved", "at-restore", "at-next", "already-ineligible"],
        vec![
            reminder("saved", "old", 130, NotStarted),
            reminder("at-restore", "exact", 100, Upcoming),
            reminder("at-next", "next", 120, Upcoming),
            reminder("already-ineligible", "late", 140, Upcoming),
        ],
    );
    let choices = evidence(&[
        ("saved", true),
        ("at-restore", true),
        ("at-next", true),
        ("already-ineligible", false),
    ]);
    let at_restore = Review::new(&saved, 100, &choices).unwrap();
    for now in [99, 101, 119] {
        let same = Review::new(&saved, now, &choices).unwrap();
        assert_eq!(same.status(), at_restore.status());
        assert_eq!(page(&same, 0), page(&at_restore, 0));
    }
    assert_eq!(at_restore.status()["restore"]["missed"], 2);
    assert_eq!(
        at_restore.would_resume(),
        &BTreeSet::from(["at-next".to_owned()])
    );

    let next = Review::new(&saved, 120, &choices).unwrap();
    assert!(next.would_resume().is_empty());
    assert_ne!(at_restore.review_id(), next.review_id());
    assert_eq!(
        page(&next, 0)["reminders"][1],
        json!({
            "flow_id": "at-next", "at_ms": 120, "outcome": "not_started",
        })
    );
    let late = Review::new(&saved, 140, &choices).unwrap();
    assert!(late.would_resume().is_empty());
    assert_eq!(late.status()["restore"]["missed"], 4);
    assert_eq!(late.page(RUN, next.review_id(), 0), Err(PageError::Stale));
    assert_eq!(saved.reminders[2].outcome, Upcoming);
}

#[test]
fn review_refuses_malformed_evidence_and_page_requests_without_details() {
    let saved = summary(&["private-flow"], vec![]);
    let choices = evidence(&[("private-flow", true)]);
    let review = Review::new(&saved, 100, &choices).unwrap();
    assert_eq!(format!("{review:?}"), "Review { .. }");
    assert_eq!(format!("{:?}", choices["private-flow"]), "Evidence { .. }");
    assert_eq!(
        page(&review, 0),
        json!({"restore": review.status()["restore"], "reminders": [], "next_offset": null}),
    );
    assert_eq!(
        review.page(RUN, review.review_id(), 1),
        Err(PageError::InvalidOffset)
    );
    assert_eq!(
        review.page(RUN, review.review_id(), usize::MAX),
        Err(PageError::InvalidOffset)
    );
    assert_eq!(
        review.page("private-wrong-run", review.review_id(), 0),
        Err(PageError::Stale)
    );
    assert_eq!(
        review.page(RUN, "private-wrong-revision", usize::MAX),
        Err(PageError::Stale)
    );
    assert_eq!(PageError::Stale.to_string(), "stale restore review");

    for inexact in [
        evidence(&[]),
        evidence(&[("private-other-flow", true)]),
        evidence(&[("private-flow", true), ("private-other-flow", false)]),
    ] {
        assert_eq!(
            Review::new(&saved, 100, &inexact).unwrap_err(),
            CoreError::Invalid("restore review evidence does not match the held flows".into()),
        );
    }
    for invalid in [
        summary(&["private-flow", "private-flow"], vec![]),
        summary(&[""], vec![]),
        Summary {
            run_id: String::new(),
            ..saved.clone()
        },
        summary(
            &["private-flow"],
            vec![reminder("private-flow", "", 1, Upcoming)],
        ),
        summary(
            &["private-flow"],
            vec![reminder("", "private-trigger", 1, NotStarted)],
        ),
        summary(
            &["private-flow"],
            vec![
                reminder("private-flow", "private-trigger", 1, NotStarted),
                reminder("private-flow", "private-trigger", 2, StartedUnknown),
            ],
        ),
    ] {
        let error = Review::new(&invalid, 100, &choices).unwrap_err();
        assert!(matches!(error, CoreError::Corrupt(_)));
        assert!(!format!("{error:?} {error}").contains("private-"));
    }
}

#[test]
fn review_pages_at_most_one_hundred_occurrences_with_terminal_null() {
    let saved = summary(
        &[],
        (0..205)
            .rev()
            .map(|due_ms| reminder("flow", &format!("trigger-{due_ms}"), due_ms, NotStarted))
            .collect(),
    );
    let review = Review::new(&saved, 100, &evidence(&[])).unwrap();
    let first = page(&review, 0);
    let second = page(&review, first["next_offset"].as_u64().unwrap() as usize);
    let last = page(&review, second["next_offset"].as_u64().unwrap() as usize);
    assert_eq!(first["next_offset"], 100);
    assert_eq!(second["next_offset"], 200);
    assert_eq!(last["next_offset"], Value::Null);
    for (response, count) in [(&first, 100), (&second, 100), (&last, 5)] {
        assert_eq!(response["restore"], review.status()["restore"]);
        assert_eq!(response["reminders"].as_array().unwrap().len(), count);
    }
    let due: Vec<_> = [&first, &second, &last]
        .into_iter()
        .flat_map(|response| {
            response["reminders"]
                .as_array()
                .unwrap()
                .iter()
                .map(|row| row["at_ms"].as_i64().unwrap())
        })
        .collect();
    assert_eq!(due, (0..205).collect::<Vec<_>>());
    assert_eq!(
        review.page(RUN, review.review_id(), 205),
        Err(PageError::InvalidOffset)
    );
}

#[test]
fn review_page_counts_escaped_unicode_json_bytes() {
    let note = format!("🧭 café\n{}", "\0\"\\".repeat(1_300));
    assert!(note.len() <= 4_096);
    let saved = summary(
        &[],
        (0..7)
            .map(|due_ms| Reminder {
                note: Some(note.clone()),
                ..reminder("flow", &format!("trigger-{due_ms}"), due_ms, NotStarted)
            })
            .collect(),
    );
    let review = Review::new(&saved, 100, &evidence(&[])).unwrap();
    let first = page(&review, 0);
    let last = page(&review, 4);
    assert_eq!(first["next_offset"], 4);
    assert_eq!(last["next_offset"], Value::Null);
    for (answer, count) in [(first, 4), (last, 3)] {
        let serialized = serde_json::to_string(&answer).unwrap();
        assert!(serialized.len() <= 65_536);
        assert!(serialized.contains("🧭 café\\n\\u0000\\\"\\\\"));
        let rows = answer["reminders"].as_array().unwrap();
        assert_eq!(rows.len(), count);
        assert!(rows.iter().all(|row| row["note"] == note));
    }
}

#[test]
fn review_page_includes_whole_envelope_in_exact_byte_limit_and_refuses_oversized_row() {
    let mut saved = summary(&[], vec![reminder("flow", "first", 1, NotStarted)]);
    let choices = evidence(&[]);
    let small = Review::new(&saved, 100, &choices).unwrap();
    let base_size = serde_json::to_vec(&page(&small, 0)).unwrap().len();
    saved.run_id.push_str(&"r".repeat(65_536 - base_size));
    let exact = Review::new(&saved, 100, &choices).unwrap();
    let full = exact.page(&saved.run_id, exact.review_id(), 0).unwrap();
    assert_eq!(serde_json::to_vec(&full).unwrap().len(), 65_536);

    saved.run_id.push('r');
    let over = Review::new(&saved, 100, &choices).unwrap();
    assert_eq!(
        over.page(&saved.run_id, over.review_id(), 0),
        Err(PageError::RowTooLarge)
    );
    saved.run_id.push_str(&"r".repeat(base_size));
    let envelope = Review::new(&saved, 100, &choices).unwrap();
    assert_eq!(
        envelope.page(&saved.run_id, envelope.review_id(), 0),
        Err(PageError::EnvelopeTooLarge)
    );

    saved.run_id = RUN.into();
    saved
        .reminders
        .push(reminder(&"\"".repeat(33_000), "huge", 2, NotStarted));
    let review = Review::new(&saved, 100, &choices).unwrap();
    let prefix = page(&review, 0);
    assert_eq!(
        prefix["reminders"],
        json!([
            {"flow_id": "flow", "at_ms": 1, "outcome": "not_started"},
        ])
    );
    assert_eq!(prefix["next_offset"], 1);
    assert_eq!(
        review.page(RUN, review.review_id(), 1),
        Err(PageError::RowTooLarge)
    );
}
