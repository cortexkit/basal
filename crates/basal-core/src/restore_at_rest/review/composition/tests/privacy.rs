use serde_json::json;

use super::*;

const NOTE: &str = "note-sentinel-restore-review";
const SCRIPT: &str = "script-sentinel-restore-review";
const SETTINGS: &str = "settings-sentinel-restore-review";

fn assert_redacted(rendered: &str) {
    for text in [NOTE, SCRIPT, SETTINGS] {
        assert!(
            !rendered.contains(text),
            "private review text in Debug or error"
        );
    }
}

#[test]
fn composed_debug_and_errors_redact_private_text_but_the_reminder_page_keeps_its_note() {
    let fixture = Fixture::new("review-privacy");
    let store = fixture.store();
    let clock = Clock::manual(END - 1);
    store.set_clock(clock.clone());
    store
        .write(|tx| {
            add_flow(tx, "ordinary", "own", None, false);
            own_payload(tx, "ordinary", &format!("return 1; // {SCRIPT}"), "{}")?;
            tx.execute(
                "UPDATE flows SET params=?1 WHERE flow_id='ordinary'",
                [json!({"value": SETTINGS}).to_string()],
            )?;
            add_flow(tx, "reminder", "template", None, false);
            tx.execute(
                "UPDATE flows SET package='remind-at' WHERE flow_id='reminder'",
                [],
            )?;
            let at = jiff::Timestamp::from_millisecond(END).unwrap().to_string();
            let params = json!({"at": at, "note": NOTE}).to_string();
            tx.execute(
                "UPDATE template_instances SET params=?1 WHERE flow_id='reminder'",
                [params],
            )?;
            schedule(tx, "reminder", &one_shot(END), Some(END), false);
            Ok(())
        })
        .unwrap();
    let summary = prepare(store, INPUTS).unwrap();
    assert_eq!(summary.reminders[0].note.as_deref(), Some(NOTE));
    assert_redacted(&format!("{summary:?} {:?}", summary.reminders));

    clock.set(END);
    let pending = open_snapshot(store).unwrap();
    let SnapshotRead::AdvancementNeeded(observed) = &pending else {
        panic!("expected a crossing");
    };
    assert_redacted(&format!("{pending:?} {observed:?}"));
    let snapshot = held(store);
    let rows = snapshot.candidates().collect::<Vec<_>>();
    let mut findings = cleared(&snapshot);
    let review = joined(&snapshot);
    assert_redacted(&format!(
        "{snapshot:?} {rows:?} {:?} {findings:?} {review:?}",
        snapshot.candidates
    ));
    let page = review
        .page(snapshot.run_id(), review.review_id(), 0)
        .unwrap();
    assert_eq!(page["reminders"][0]["note"], NOTE);
    assert!(!page.to_string().contains(SCRIPT));
    assert!(!page.to_string().contains(SETTINGS));

    let current = store
        .write(|tx| recompute(store, tx, review.review_id(), &findings))
        .unwrap();
    assert!(matches!(current, Recompute::Current(_)));
    assert_redacted(&format!("{current:?}"));

    findings[0].flow_id = NOTE.into();
    let rejected = snapshot.join(&findings).unwrap();
    assert!(matches!(rejected, Join::Rejected(Rejection::InvalidSet)));
    assert_redacted(&format!("{rejected:?} {findings:?}"));

    store
        .write(|tx| {
            tx.execute(
                "UPDATE schedules SET spec=?1 WHERE flow_id='reminder'",
                [SETTINGS],
            )?;
            Ok(())
        })
        .unwrap();
    let snapshot = read_store(store).unwrap().unwrap();
    let review = joined(&snapshot);
    assert!(review.timing_unknown("reminder"));
    assert_redacted(&format!(
        "{snapshot:?} {review:?} {}",
        review.row("reminder").unwrap()
    ));

    store.write(|tx| {
        tx.execute("UPDATE meta SET value=json_set(value, '$.version', ?1) WHERE key='restore.at_rest'", [NOTE])?;
        Ok(())
    }).unwrap();
    let error = read_store(store).unwrap_err();
    assert_eq!(
        error,
        CoreError::Corrupt("restore.at_rest: invalid record".into())
    );
    assert_redacted(&format!("{error:?} {error}"));
}
