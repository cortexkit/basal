use super::*;
use sha2::{Digest, Sha256};

fn samples() -> Value {
    let saved = summary(
        &[
            "automation-ready",
            "automation-blocked",
            "reminder-note",
            "reminder-unknown",
        ],
        vec![
            Reminder {
                agent_id: Some("Fonso".into()),
                note: Some("  Café 🧭\nSend a note  ".into()),
                ..reminder("reminder-note", "trigger-note", 90, NotStarted)
            },
            reminder("reminder-unknown", "trigger-unknown", 91, StartedUnknown),
        ],
    );
    let choices = evidence(&[
        ("automation-ready", true),
        ("automation-blocked", false),
        ("reminder-note", true),
        ("reminder-unknown", true),
    ]);
    let mixed = Review::new(&saved, 100, &choices).unwrap();
    assert_eq!(mixed.status()["restore"]["count"], 1);
    assert_eq!(mixed.status()["restore"]["missed"], 2);
    assert_eq!(mixed.row("automation-ready").unwrap()["would_resume"], true);
    assert_eq!(
        mixed.row("automation-blocked").unwrap()["would_resume"],
        false
    );
    assert_eq!(
        page(&mixed, 0)["reminders"],
        json!([
            {"flow_id": "reminder-note", "agent_id": "Fonso", "note": "  Café 🧭\nSend a note  ", "title": "Café 🧭 Send a note", "at_ms": 90, "outcome": "not_started"},
            {"flow_id": "reminder-unknown", "at_ms": 91, "outcome": "started_unknown"},
        ])
    );
    let mixed_case = json!({
        "status": mixed.status(),
        "rows": {
            "automation-ready": mixed.row("automation-ready").unwrap(),
            "automation-blocked": mixed.row("automation-blocked").unwrap(),
            "reminder-note": mixed.row("reminder-note").unwrap(),
            "reminder-unknown": mixed.row("reminder-unknown").unwrap(),
        },
        "page": page(&mixed, 0),
    });

    let future = summary(
        &["reminder-upcoming"],
        vec![reminder(
            "reminder-upcoming",
            "trigger-upcoming",
            120,
            Upcoming,
        )],
    );
    let future_choices = evidence(&[("reminder-upcoming", true)]);
    let before = Review::new(&future, 110, &future_choices).unwrap();
    let after = Review::new(&future, 120, &future_choices).unwrap();
    assert_eq!(before.status()["restore"]["missed"], 0);
    assert_eq!(after.status()["restore"]["missed"], 1);
    assert_ne!(before.review_id(), after.review_id());
    assert_eq!(
        after.page(RUN, before.review_id(), 0),
        Err(PageError::Stale)
    );
    let deadline = json!({
        "before": {"status": before.status(), "row": before.row("reminder-upcoming").unwrap(), "page": page(&before, 0)},
        "after": {"status": after.status(), "row": after.row("reminder-upcoming").unwrap(), "page": page(&after, 0)},
    });

    let many = summary(
        &[],
        (0..101)
            .rev()
            .map(|n| reminder("reminder-many", &format!("trigger-{n}"), n, NotStarted))
            .collect(),
    );
    let many_review = Review::new(&many, 100, &evidence(&[])).unwrap();
    let first = page(&many_review, 0);
    assert_eq!(first["next_offset"], 100);
    let second = page(&many_review, 100);
    assert_eq!(second["next_offset"], Value::Null);
    assert_eq!(first["reminders"].as_array().unwrap().len(), 100);
    assert_eq!(second["reminders"].as_array().unwrap().len(), 1);
    let empty = Review::new(&summary(&[], vec![]), 100, &evidence(&[])).unwrap();

    json!({
        "mixed": mixed_case,
        "deadline": deadline,
        "pagination": {"status": many_review.status(), "pages": [first, second]},
        "zero_missed": {"status": empty.status(), "page": page(&empty, 0)},
    })
}

#[test]
fn restore_review_vectors_match_projections_and_sha256sums() {
    let actual = samples();
    let mut legacy = actual.clone();
    for row in legacy["mixed"]["rows"]
        .as_object_mut()
        .unwrap()
        .values_mut()
    {
        row.as_object_mut().unwrap().remove("causes");
    }
    for moment in ["before", "after"] {
        legacy["deadline"][moment]["row"]
            .as_object_mut()
            .unwrap()
            .remove("causes");
    }
    check_set("restore-review-v1-pretag", &legacy, false);

    let mut with_causes = actual;
    with_causes["cause_rows"] = Value::Object(super::super::review::cause_tests::samples());
    check_set(
        "restore-review-v1-pretag3",
        &with_causes,
        std::env::var_os("BASAL_WRITE_VECTORS").is_some(),
    );
}

fn check_set(name: &str, actual: &Value, write: bool) {
    let text = serde_json::to_string_pretty(actual).unwrap() + "\n";
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors")
        .join(name);
    let readme = std::fs::read(dir.join("README.md")).unwrap();
    let sums = format!(
        "{:x}  README.md\n{:x}  cases.json\n",
        Sha256::digest(&readme),
        Sha256::digest(text.as_bytes())
    );
    if write {
        std::fs::write(dir.join("cases.json"), &text).unwrap();
        std::fs::write(dir.join("SHA256SUMS"), &sums).unwrap();
    }
    let recorded = std::fs::read_to_string(dir.join("cases.json")).unwrap();
    assert_eq!(recorded, text, "restore review projection drift");
    assert_eq!(
        std::fs::read_to_string(dir.join("SHA256SUMS")).unwrap(),
        sums
    );
    for internal in [
        "trigger_id",
        "trigger-note",
        "trigger-unknown",
        "trigger-upcoming",
        "trigger-0",
        "identity_digest",
        "eligible",
        "old_rows_through",
        "restored_programs_digest",
        "program-set",
    ] {
        assert!(
            !recorded.contains(internal),
            "internal field disclosed: {internal}"
        );
    }
}
