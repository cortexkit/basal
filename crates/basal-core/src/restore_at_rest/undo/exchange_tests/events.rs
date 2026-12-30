use super::*;

use basal_proto::JsonText;
use rusqlite::{OptionalExtension, params};

use crate::admission::{Admission, trigger_key};
use crate::events::Notice;
use crate::exchanged_requests::Identity;

const FLOW: &str = "undo-events";

fn notice(key: &str, published_at_ms: i64) -> Notice {
    Notice {
        published_at_ms,
        subject: "ck.account.event.source.changed.v1".into(),
        event_key: key.into(),
        digest: "b".repeat(64),
        headers: Default::default(),
    }
}

fn seed(rt: &Runtime, id: &str, trigger: serde_json::Value, template: bool) {
    let mut manifest = json!({
        "id": id, "version": 1, "purpose": "Test event carry across Undo",
        "explanation": "Checks which triggers can start after returning to an earlier store.",
        "trigger": trigger,
    });
    if template {
        manifest["params"] = json!({});
        manifest["template"] = json!({"max_per_agent":10,"max_lifetime":"1d"});
    }
    crate::test_support::seed_stored_version(rt, "return true;", &manifest.to_string(), template)
        .unwrap();
}

fn inbox_run(rt: &Runtime, flow: &str, trigger_id: &str) -> Option<String> {
    rt.store()
        .read(|conn| {
            Ok(conn
                .query_row(
                    "SELECT run_id FROM trigger_inbox WHERE flow_id=?1 AND trigger_id=?2",
                    params![flow, trigger_id],
                    |r| r.get(0),
                )
                .optional()?)
        })
        .unwrap()
}

fn receipt(rt: &Runtime, notice: &Notice) -> Option<String> {
    rt.store()
        .read(|conn| {
            Ok(conn.query_row(
                "SELECT state FROM event_receipts WHERE flow_id=?1 AND subject=?2 AND event_key=?3",
                params![FLOW, notice.subject, notice.event_key],
                |r| r.get(0),
            ).optional()?)
        })
        .unwrap()
}

fn deliver_event(rt: &Runtime, notice: &Notice) -> crate::events::Report {
    rt.admit_events(std::slice::from_ref(notice)).unwrap()
}

fn admit_event(rt: &Runtime, notice: &Notice) -> String {
    assert_eq!(
        deliver_event(rt, notice).admitted,
        1,
        "{}",
        notice.event_key
    );
    inbox_run(rt, FLOW, &notice.trigger_id()).unwrap()
}

#[test]
fn undo_events_settle_queued_duplicates_on_restart_and_refuse_redelivery() {
    let original = Disk::new("event-original");
    let vault = Arc::new(Vault::default());
    let rt = original.runtime(&vault, 1_000);
    seed(
        &rt,
        FLOW,
        json!({"events":[{"module":"source","name":"changed","version":1}]}),
        false,
    );
    let donor = Disk::backup(rt.store(), "event-backup-source");

    let queued_match = notice("queued-match", PLACED + 2);
    let original_only = notice("original-only", PLACED - 1);
    let only_in_replacement = notice("replacement-only", PLACED + 2);
    let pruned = notice("pruned-in-replacement", PLACED + 2);
    let from_backup = notice("admitted-before-place", PLACED - 10);
    rt.config().clock.set(PLACED - 1);
    rt.drain().unwrap();
    assert_eq!(
        rt.admit_events(&[queued_match.clone(), original_only.clone()])
            .unwrap()
            .queued,
        2
    );
    drop(rt);

    let rt = donor.runtime(&vault, PLACED - 10);
    let backup_run = admit_event(&rt, &from_backup);
    rt.cancel(&backup_run, "operator").unwrap();
    let replacement = Disk::backup(rt.store(), "event-replacement");
    drop(rt);
    replacement.prepare(PLACEMENT, ReleaseChoice::SwitchBackOn);

    let rt = replacement.runtime(&vault, PLACED + 2);
    let new_run = admit_event(&rt, &pruned);
    rt.cancel(&new_run, "operator").unwrap();
    let pruned_runs = crate::run_retention::prune(rt.store(), PLACED + 3, 0)
        .unwrap()
        .pruned;
    assert!(pruned_runs.contains(&new_run));
    assert!(pruned_runs.contains(&backup_run));
    assert!(inbox_run(&rt, FLOW, &pruned.trigger_id()).is_none());
    assert!(inbox_run(&rt, FLOW, &from_backup.trigger_id()).is_none());
    for event in [&queued_match, &only_in_replacement] {
        let run = admit_event(&rt, event);
        rt.cancel(&run, "operator").unwrap();
    }
    drop(rt);

    let handoff = replacement.capture(PLACEMENT, UNDONE);
    assert_eq!(handoff.effects.replacement_use(), ReplacementUse::Used);
    let mut digests = [&queued_match, &only_in_replacement, &pruned, &from_backup].map(|event| {
        let key = trigger_key(FLOW, &event.trigger_id());
        Identity::Event { trigger_key: &key }.digest()
    });
    digests.sort_unstable();
    let expected = digests
        .iter()
        .map(|digest| crate::ids::hex(digest))
        .collect::<String>();
    assert_eq!(
        serde_json::to_value(&handoff.effects).unwrap()["requests"]["event"],
        expected
    );
    original.apply("event-undo", PLACEMENT, UNDONE, &handoff);

    let returned = original.runtime(&vault, UNDONE);
    assert_eq!(
        receipt(&returned, &queued_match).as_deref(),
        Some("backlog")
    );
    returned.undrain().unwrap();
    // Both queued notices settle without a new delivery, but only the novel one admits a run.
    assert_eq!(returned.drain_event_backlog().unwrap(), 1);
    assert_eq!(returned.drain_event_backlog().unwrap(), 0);
    assert_eq!(
        receipt(&returned, &queued_match).as_deref(),
        Some("admitted")
    );
    assert!(inbox_run(&returned, FLOW, &queued_match.trigger_id()).is_none());
    let run = inbox_run(&returned, FLOW, &original_only.trigger_id()).unwrap();
    returned.cancel(&run, "operator").unwrap();
    assert_eq!(deliver_event(&returned, &original_only).duplicate, 1);
    for event in [&only_in_replacement, &pruned, &from_backup] {
        let report = deliver_event(&returned, event);
        assert_eq!(
            (report.duplicate, report.admitted),
            (1, 0),
            "{}",
            event.event_key
        );
        assert!(receipt(&returned, event).is_none());
        assert!(inbox_run(&returned, FLOW, &event.trigger_id()).is_none());
    }
    let different = notice("different-event", UNDONE);
    admit_event(&returned, &different);
    assert_eq!(deliver_event(&returned, &different).duplicate, 1);
    vault.assert_done();
}

#[test]
fn undo_events_do_not_carry_creation_schedule_or_manual_triggers() {
    let original = Disk::new("trigger-original");
    let vault = Arc::new(Vault::default());
    let rt = original.runtime(&vault, 1_000);
    seed(
        &rt,
        "undo-setup",
        json!({"on_create":true,"schedule":{"interval":"1h"}}),
        true,
    );
    seed(
        &rt,
        "undo-schedule",
        json!({"schedule":{"interval":"1m"}}),
        false,
    );
    let replacement = Disk::backup(rt.store(), "trigger-replacement");
    drop(rt);
    replacement.prepare(PLACEMENT, ReleaseChoice::SwitchBackOn);

    let create = |rt: &Runtime| {
        rt.instantiate("undo-setup", 1, "exchange-agent", &json!({}), "1h")
            .unwrap()["flow_id"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    let rt = replacement.runtime(&vault, PLACED + 2);
    let copy = create(&rt);
    let created = inbox_run(&rt, &copy, "created:1").unwrap();
    let Admission::Admitted { run_id: manual } = rt
        .admit_trigger("undo-schedule", "manual:ordinary", JsonText::null())
        .unwrap()
    else {
        panic!("expected a manual run");
    };
    rt.cancel(&manual, "operator").unwrap();
    rt.config().clock.set(UNDONE - 1);
    let fired = rt.scheduler().unwrap().tick().unwrap();
    let scheduled = fired
        .admitted
        .iter()
        .find(|fire| fire.flow_id == "undo-schedule")
        .unwrap()
        .admission
        .run_id()
        .unwrap();
    let event_string = |handoff: &CapturedUndoEffects| {
        serde_json::to_value(&handoff.effects).unwrap()["requests"]["event"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    assert_eq!(event_string(&replacement.capture(PLACEMENT, UNDONE)), "");

    for run in [&created, scheduled] {
        rt.cancel(run, "operator").unwrap();
    }
    let pruned = crate::run_retention::prune(rt.store(), UNDONE, 0)
        .unwrap()
        .pruned;
    for run in [&created, &manual, scheduled] {
        assert!(pruned.iter().any(|id| id == run), "{run}");
    }
    drop(rt);

    let handoff = replacement.capture(PLACEMENT, UNDONE);
    assert_eq!(event_string(&handoff), "");
    original.apply("creation-undo", PLACEMENT, UNDONE, &handoff);
    let returned = original.runtime(&vault, UNDONE);
    assert_eq!(create(&returned), copy);
    assert!(inbox_run(&returned, &copy, "created:1").is_some());
    assert_eq!(
        returned
            .store()
            .read(|conn| {
                Ok(conn.query_row(
                    "SELECT count(*) FROM trigger_inbox WHERE flow_id=?1",
                    [&copy],
                    |r| r.get::<_, i64>(0),
                )?)
            })
            .unwrap(),
        1
    );
    vault.assert_done();
}
