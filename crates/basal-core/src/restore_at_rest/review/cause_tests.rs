use cortexkit_causes::{CauseList, Causes};
use serde_json::{Map, Value, json};

use super::{Finding, Join, Permission, Replacement, Review, Snapshot, read_store};
use crate::clock::Clock;
use crate::restore_at_rest::{
    interrupted::tests::Fixture,
    prepare,
    review::candidates::tests::{INPUTS, approve_own},
    stopped::tests::{add_flow, one_shot, schedule},
};

fn prepared() -> Fixture {
    let fixture = Fixture::new("restore-review-causes");
    let store = fixture.store();
    store
        .write(|tx| {
            for (flow, kind) in [
                ("reminder", "template"),
                ("watch", "template"),
                ("retired-owner", "persona"),
                ("retired-flow", "own"),
                ("persona", "catalog"),
                ("catalog", "catalog"),
                ("registered", "persona"),
                ("grant", "own"),
                ("unverified", "own"),
                ("permission", "own"),
                ("folder", "own"),
                ("ready", "own"),
            ] {
                add_flow(tx, flow, kind, None, false);
            }
            add_flow(tx, "prior-pause", "own", Some("operator:person"), false);
            for flow in ["permission", "folder", "ready"] {
                approve_own(tx, flow)?;
            }
            schedule(tx, "reminder", &one_shot(25_000), Some(25_000), false);
            // Give rows overlapping blockers to check the order of the causes.
            tx.execute_batch(
                "UPDATE flows SET package='remind-at' WHERE flow_id='reminder';
                 UPDATE flows SET agent_retirement='{}' WHERE flow_id IN ('watch', 'retired-flow');
                 UPDATE flows SET owner='retired-agent' WHERE flow_id='retired-owner';
                 INSERT INTO retired_agent_confirmations(agent_id,status,confirmed_at_ms)
                 VALUES ('retired-agent','retired',1);
                 UPDATE flows SET persona_id='persona-a' WHERE flow_id='persona';
                 INSERT INTO package_versions(package,version,script,manifest,code_hash,registered_at)
                 VALUES ('registered',2,'return 1;','{}',zeroblob(32),1);
                 INSERT INTO persona_off VALUES ('persona','persona-a','operator',1),
                                                ('retired-owner','persona-a','operator',1);
                 INSERT INTO flow_grant_losses(flow_id,provider,grant_key,grant_label,echoable,
                                               run_id,version,state,next_poll_at,lost_at)
                 VALUES ('catalog','p','a','a',0,'run',2,'stopped',1,1),
                        ('grant','p','a','a',0,'run',2,'stopped',1,1);",
            )?;
            Ok(())
        })
        .unwrap();
    prepare(store, INPUTS).unwrap();
    store.set_clock(Clock::manual(75_000));
    fixture
}

fn findings(snapshot: &Snapshot) -> Vec<Finding> {
    snapshot
        .candidates()
        .map(|row| Finding {
            flow_id: row.flow_id.into(),
            candidate_digest: row.digest,
            facts_digest: [1; 32],
            permission: if matches!(row.flow_id, "permission" | "unverified") {
                Permission::Refused
            } else if matches!(row.flow_id, "catalog" | "registered") {
                Permission::Unavailable
            } else {
                Permission::Cleared
            },
            key_confirmed: false,
            replacement: if matches!(row.flow_id, "folder" | "permission" | "unverified") {
                Replacement::FolderNeeded
            } else if matches!(row.flow_id, "catalog" | "registered") {
                Replacement::Unavailable
            } else {
                Replacement::Cleared
            },
        })
        .collect()
}

fn joined(snapshot: &Snapshot, findings: &[Finding]) -> Review {
    let result = snapshot.join(findings).unwrap();
    let Join::Review(review) = result else {
        panic!("expected a review, got {result:?}");
    };
    review
}

fn assert_cause(review: &Review, flow: &str, code: &str, group: &str) -> Value {
    let row = review.row(flow).unwrap();
    assert_eq!(row["would_resume"], false, "{flow}");
    assert_eq!(
        row["causes"],
        json!([{"code": code, "group": group}]),
        "{flow}"
    );
    row
}

pub(in crate::restore_at_rest) fn samples() -> Map<String, Value> {
    let fixture = prepared();
    let snapshot = read_store(fixture.store()).unwrap().unwrap();
    assert_eq!(snapshot.effective_cutoff(), 75_000);
    let supplied = findings(&snapshot);
    let review = joined(&snapshot, &supplied);
    assert!(
        review
            .would_resume()
            .iter()
            .map(String::as_str)
            .eq(["ready"])
    );
    assert_eq!(review.status()["restore"]["missed"], 1);
    assert!(review.row("ready").unwrap().get("causes").is_none());
    for flow in ["absent", "prior-pause"] {
        assert!(review.row(flow).is_none(), "{flow}");
    }

    let list =
        CauseList::parse(include_bytes!("../../../../basal-module/causes-basal.json")).unwrap();
    [
        ("reminder", "restore_reminder_missed", "other"),
        ("watch", "restore_time_ended", "other"),
        ("retired-owner", "agent_retired", "not_found"),
        ("retired-flow", "agent_retired", "not_found"),
        ("persona", "persona_off", "settings"),
        ("catalog", "restore_kind_stays_off", "settings"),
        (
            "registered",
            "restore_package_approval_required",
            "permission",
        ),
        ("grant", "permission_lost", "permission"),
        ("unverified", "restore_not_verified", "other"),
        ("permission", "restore_permission_needed", "permission"),
        ("folder", "restore_folder_needed", "settings"),
    ]
    .into_iter()
    .map(|(flow, code, group)| {
        let row = assert_cause(&review, flow, code, group);
        let causes = Causes::from_object(&row).unwrap();
        list.allows(&causes.as_slice()[0]).unwrap();
        (flow.to_owned(), row)
    })
    .collect()
}

#[test]
fn folder_needed_is_distinct_from_generic_refusal_and_unavailable_findings() {
    let fixture = prepared();
    let snapshot = read_store(fixture.store()).unwrap().unwrap();
    let mut supplied = findings(&snapshot);
    let explicit = joined(&snapshot, &supplied);
    assert_cause(&explicit, "folder", "restore_folder_needed", "settings");

    for (permission, replacement) in [
        (Permission::Cleared, Replacement::Refused),
        (Permission::Cleared, Replacement::Unavailable),
        (Permission::Unavailable, Replacement::Cleared),
    ] {
        let folder = supplied.iter_mut().find(|f| f.flow_id == "folder").unwrap();
        folder.permission = permission;
        folder.replacement = replacement;
        let generic = joined(&snapshot, &supplied);
        assert_cause(&generic, "folder", "restore_not_verified", "other");
        assert_eq!(generic.would_resume(), explicit.would_resume());
        assert_ne!(generic.review_id(), explicit.review_id());
    }
}
