use std::sync::Arc;

use basal_host::{
    DecisionPath, MockCatalog,
    consent::{InstallAnswer, InstallChoice, InstallKind},
    mock::MockHost,
};
use basal_proto::JsonText;
use rusqlite::{Connection, Transaction, params};

use super::{
    FinishDecision, FinishOutcome, Fixture, INPUTS, Inputs, add_flow, check_repeat, finish,
    finish_unchanged, open, prepare, review,
};
use crate::{
    Clock, Config, NoHooks, Result, Runtime, Store,
    admission::Admission,
    install::{self, Actor, ApprovalProof, ApprovalProvenance, EnableChange, InstallError},
    restore_at_rest::RestoredCustomOrigin,
    restore_at_rest::interrupted::tests::dump,
};
use serde_json::json;

#[path = "floor_status_tests.rs"]
mod floor_status;
#[path = "resume_settlement_tests.rs"]
mod resume_settlement;

const SCRIPT: &str = "return 'saved code';";
const MANIFEST: &str = r#"{"id":"paused","version":2,"trigger":{"schedule":{"interval":"1h"}}}"#;
const DONOR: Inputs<'static> = Inputs {
    this_computer: false,
    ..INPUTS
};
const LATER: Inputs<'static> = Inputs {
    run_id: "finish-later-restore",
    this_computer: true,
    restored_at_ms: 30_000,
    read_at_ms: 40_000,
};

fn paused(tx: &Transaction<'_>) -> Result<()> {
    add_flow(tx, "paused", "own", Some("agent:agent-a"), false);
    review::own_payload(tx, "paused", SCRIPT, MANIFEST)?;
    tx.execute_batch(
        "UPDATE installs SET author='agent-a', install_id='source-install', approval_kind='card',
             approval_ref='source-approval', approved_at=12, loop_override=1 WHERE flow_id='paused';
         INSERT INTO install_cards (card_id,flow_id,version,code_hash,author,card,state,decided_by,created_at,decided_at,install_id,request_id)
             SELECT 'closed-source-card','paused',version,code_hash,author,'{}','approved','operator',5,12,install_id,'source-approval'
             FROM installs WHERE flow_id='paused';
         INSERT INTO installs (flow_id,version,code_hash,manifest,script,author,state,installed_at,approved_at,approval_ref)
             VALUES ('paused',1,zeroblob(32),'{}','return 1;','agent-a','superseded',1,2,'older-approval'),
                    ('paused',3,zeroblob(32),'{}','return 3;','agent-a','validated',20,NULL,NULL);",
    )?;
    super::schedule(tx, "paused", r#"{"interval":"1h"}"#, None, true);
    Ok(())
}

fn open_at(f: &Fixture, inputs: Inputs<'_>) -> Store {
    let store = open(f.root()).unwrap();
    store.set_clock(Clock::manual(inputs.read_at_ms));
    store
}

fn runtime(f: &Fixture, inputs: Inputs<'_>) -> Runtime {
    Runtime::new(
        Arc::new(open_at(f, inputs)),
        Arc::new(MockHost::new()),
        Arc::new(MockCatalog::standard()),
        Arc::new(NoHooks),
        None,
        Config {
            clock: Clock::manual(inputs.read_at_ms),
            ..Config::default()
        },
    )
    .unwrap()
}

fn pins(conn: &Connection) -> Result<Vec<(String, u32)>> {
    Ok(conn
        .prepare("SELECT flow_id,version FROM restored_customs ORDER BY flow_id")?
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?)
}

#[test]
fn no_review_pins_the_approved_version_even_when_already_paused_or_archived() {
    for (first, chained) in [(INPUTS, false), (DONOR, false), (DONOR, true)] {
        let mut f = Fixture::new("no-review-customs");
        f.store()
            .write(|tx| {
                paused(tx)?;
                for (id, kind, removed) in [
                    ("archived", "own", false),
                    ("removed", "own", true),
                    ("revoked", "own", false),
                    ("expired", "own", false),
                    ("package", "package", false),
                    ("template", "template", false),
                    ("catalog", "catalog", false),
                    ("unfinished-move", "own", false),
                ] {
                    add_flow(tx, id, kind, Some("operator:person"), removed);
                    review::own_payload(tx, id, "return 2;", "{}")?;
                }
                tx.execute_batch(
                    "UPDATE flows SET owner='archived-agent' WHERE flow_id='archived';
                     INSERT INTO agent_move_holds VALUES ('archived-agent','archived','saved-archive','archive',1);
                     UPDATE installs SET revoked_at=7 WHERE flow_id='revoked';
                     UPDATE installs SET state='validated',approval_ref=NULL WHERE flow_id IN ('expired','unfinished-move');
                     UPDATE flows SET approved_version=NULL WHERE flow_id IN ('expired','unfinished-move');
                     INSERT INTO install_cards (card_id,flow_id,version,code_hash,author,card,state,decided_by,created_at,decided_at)
                         SELECT 'expired-card',flow_id,version,code_hash,author,'{}','expired','basal',2,3
                         FROM installs WHERE flow_id='expired';",
                )?;
                crate::restore_at_rest::moved::tests::seed_wait(
                    tx, "unfinished-move", "saved-move", 2,
                    crate::restore_at_rest::moved::tests::ENABLED, 3,
                )
            })
            .unwrap();
        assert!(prepare(f.store(), first).unwrap().held_flow_ids.is_empty());
        let inputs = if chained {
            let summary = prepare(f.store(), LATER).unwrap();
            assert!(summary.replacement_checks_pending);
            LATER
        } else {
            first
        };
        drop(f.take_reopened());
        let held = open_at(&f, inputs);
        let before = held
            .read(|conn| Ok((dump(conn, "installs"), dump(conn, "install_cards"))))
            .unwrap();
        let decide = || FinishDecision::NoReview;
        assert_eq!(
            finish(&held, inputs.run_id, decide()).unwrap(),
            FinishOutcome::Recorded { receipt: None }
        );
        assert_eq!(
            check_repeat(&held, inputs.run_id, decide()),
            FinishOutcome::Repeat { receipt: None }
        );
        drop(held);
        let released = open_at(&f, inputs);
        released.read(|conn| {
            let waits = if first.this_computer {
                vec![]
            } else {
                vec![("archived".into(), 2), ("paused".into(), 2)]
            };
            assert_eq!(pins(conn)?, waits);
            assert_eq!((dump(conn, "installs"), dump(conn, "install_cards")), before);
            assert!(dump(conn, "flow_version_event_outbox").is_empty());
            assert!(super::restart::enabled(conn)?.is_empty());
            assert!(conn.query_row(
                "SELECT f.approved_version IS ?1 AND f.owner='agent-a' AND f.state='disabled'
                        AND f.disabled_by='agent:agent-a' AND f.disabled_reason='prior reason' AND f.disabled_at=99
                 FROM flows f WHERE f.flow_id='paused'",
                [first.this_computer.then_some(2)], |row| row.get::<_, bool>(0),
            )?);
            assert!(conn.query_row(
                "SELECT restore->>'copied_pending'=1 AND retry_at IS NULL
                 FROM agent_move_pending WHERE flow_id='unfinished-move'",
                [], |row| row.get::<_, bool>(0),
            )?);
            Ok(())
        }).unwrap();
    }
}

#[test]
fn a_second_restore_updates_wait_origin_only_for_replacement() {
    for (prior_origin, this_computer, expected) in [
        ("own_computer", false, "another_computer"),
        ("own_computer", true, "own_computer"),
        ("another_computer", true, "another_computer"),
    ] {
        let mut f = Fixture::new("restore-customs-wait-origin");
        f.store().write(paused).unwrap();
        prepare(f.store(), DONOR).unwrap();
        drop(f.take_reopened());

        let origin = |conn: &Connection| {
            conn.query_row(
                "SELECT origin FROM restored_customs WHERE flow_id='paused'",
                [],
                |r| r.get::<_, String>(0),
            )
        };
        let held = open_at(&f, DONOR);
        finish(&held, DONOR.run_id, FinishDecision::NoReview).unwrap();
        assert_eq!(
            held.read(|conn| Ok(origin(conn)?)).unwrap(),
            "another_computer"
        );
        drop(held);

        f.reopen(LATER.read_at_ms);
        f.store()
            .write(|tx| {
                tx.execute(
                    "UPDATE restored_customs SET origin=?1 WHERE flow_id='paused'",
                    [prior_origin],
                )?;
                Ok(())
            })
            .unwrap();
        let later = Inputs {
            this_computer,
            ..LATER
        };
        let summary = prepare(f.store(), later).unwrap();
        assert_eq!(summary.replacement_checks_pending, !this_computer);
        assert!(summary.held_flow_ids.is_empty());
        drop(f.take_reopened());
        let held_again = open_at(&f, later);
        finish(&held_again, later.run_id, FinishDecision::NoReview).unwrap();
        assert_eq!(held_again.read(|conn| Ok(origin(conn)?)).unwrap(), expected);
    }
}

#[test]
fn a_second_restore_keeps_the_wait_but_retires_its_open_attempt() {
    let mut f = Fixture::new("restore-customs-second-release");
    f.store().write(paused).unwrap();
    prepare(f.store(), DONOR).unwrap();
    drop(f.take_reopened());
    let held = open_at(&f, DONOR);
    finish(&held, DONOR.run_id, FinishDecision::NoReview).unwrap();
    drop(held);

    let rt = runtime(&f, DONOR);
    let hash = crate::ids::code_hash(SCRIPT, MANIFEST);
    assert_eq!(
        rt.install_status("paused", None).unwrap(),
        json!({
            "state": "pending", "code_hash": crate::ids::hex(&hash),
        })
    );
    assert_eq!(
        rt.install_status("paused", Some(1)).unwrap(),
        json!({
            "state": "pending", "code_hash": crate::ids::hex(&[0; 32]),
        })
    );
    rt.store()
        .read(|conn| {
            assert!(install::approved(conn, "paused")?.is_none());
            assert!(crate::standing::serving_current(conn, "paused")?.is_none());
            assert!(crate::standing::scope_all(conn, DONOR.read_at_ms)?.is_empty());
            assert!(
                crate::standing::scope_one(conn, DONOR.read_at_ms, "paused", 2, None)?.is_none()
            );
            assert_eq!(
                crate::schedule::table::load(conn, "paused")?.unwrap().state,
                crate::schedule::table::ScheduleState::Disabled
            );
            Ok(())
        })
        .unwrap();
    rt.store()
        .write(|tx| crate::restore_at_rest::home_wait::clear_in_tx(tx, "agent-a"))
        .unwrap();
    assert_eq!(
        rt.admit_trigger("paused", "late-event", JsonText::null())
            .unwrap(),
        Admission::Disabled
    );
    for actor in [
        Actor::Agent("agent-a".into()),
        Actor::Operator("person".into()),
    ] {
        assert_eq!(
            rt.enable_flow_as("paused", &actor),
            Err(InstallError::RestoredApprovalRequired(
                RestoredCustomOrigin::AnotherComputer
            ))
        );
    }
    rt.store()
        .write(|tx| {
            assert!(
                install::resume_disabled(tx, "paused", DONOR.read_at_ms)?
                    == EnableChange::Unchanged
            );
            assert_eq!(
                install::approve(
                    tx,
                    "paused",
                    2,
                    &hash,
                    ("source-approval", ApprovalProvenance::Card),
                    ApprovalProof::Card,
                    DONOR.read_at_ms,
                    &Config::default().schedule
                ),
                Err(InstallError::RestoredApprovalRequired(
                    RestoredCustomOrigin::AnotherComputer
                ))
            );
            Ok(())
        })
        .unwrap();

    let (id, binding) = rt.store().write(|tx| {
        let id = crate::cards::mint_install_id(tx)?;
        let binding = json!({"attempt": 2, "install_id": id});
        tx.execute(
            "UPDATE restored_customs SET install_id=?1,revision=1 WHERE flow_id='paused'",
            [&id],
        )?;
        tx.execute(
            "UPDATE installs SET state='validated',approval_ref=NULL,approved_at=NULL,approval_kind=NULL,
                    install_id=?1 WHERE flow_id='paused' AND version=2",
            [&id],
        )?;
        tx.execute(
            "UPDATE install_cards SET state='pending',provider='approvals',request_id='old-elicitation',
                    dedup_key='old-key',install_id=?1,attempt=2,binding=?2,send_result='filed',decided_by=NULL,decided_at=NULL
             WHERE flow_id='paused' AND version=2",
            params![id,binding.to_string()],
        )?;
        Ok((id, binding))
    }).unwrap();
    let answer = InstallAnswer {
        kind: InstallKind::Flow,
        elicitation_id: "old-elicitation".into(),
        dedup_key: Some("old-key".into()),
        subject: "paused".into(),
        version: 2,
        code_hash: crate::ids::hex(&hash),
        binding,
        attempt: 2,
        choice: InstallChoice::Approved,
        presence_verified: true,
    };
    drop(rt);
    // The second backup contains the database, not the serving run log.
    std::fs::remove_dir_all(f.root().join("run-log")).unwrap();
    f.reopen(LATER.read_at_ms);
    let later = prepare(f.store(), LATER).unwrap();
    assert!(!later.replacement_checks_pending);
    assert!(later.held_flow_ids.is_empty());
    drop(f.take_reopened());

    let held_again = open_at(&f, LATER);
    held_again.write(|tx| Ok(tx.execute_batch(
        "CREATE TRIGGER reject_customs_release BEFORE DELETE ON meta
         WHEN OLD.key='restore.at_rest' AND EXISTS (
           SELECT 1 FROM restored_customs WHERE flow_id='paused' AND revision=2 AND install_id IS NULL)
         BEGIN SELECT RAISE(ABORT, 'wait changed before injected release failure'); END;",
    )?)).unwrap();
    let failure =
        finish_unchanged(&held_again, LATER.run_id, FinishDecision::NoReview).unwrap_err();
    assert!(
        failure
            .to_string()
            .contains("wait changed before injected release failure")
    );
    held_again
        .write(|tx| Ok(tx.execute_batch("DROP TRIGGER reject_customs_release")?))
        .unwrap();
    finish(&held_again, LATER.run_id, FinishDecision::NoReview).unwrap();
    drop(held_again);

    let after = runtime(&f, LATER);
    after.store().read(|conn| {
        assert_eq!(pins(conn)?, [("paused".into(), 2)]);
        assert!(conn.query_row(
            "SELECT install_id IS NULL AND revision=2 AND code_hash=?1 FROM restored_customs WHERE flow_id='paused'",
            [hash.as_slice()], |r| r.get::<_, bool>(0),
        )?);
        assert!(conn.query_row(
            "SELECT c.install_id=?1 AND c.provider IS NULL AND c.state='refused'
                    AND c.rejected_reason='backup_restored' AND i.install_id<>?1
                    AND NOT EXISTS (SELECT 1 FROM local_install_ids WHERE install_id=?1)
             FROM install_cards c JOIN installs i USING(flow_id,version) WHERE c.flow_id='paused'",
            [&id], |r| r.get::<_, bool>(0),
        )?);
        assert!(dump(conn, "outbox").is_empty());
        Ok(())
    }).unwrap();
    let before = super::snapshot_without_lease(after.store());
    assert!(
        !after
            .answer_install_on(&DecisionPath::Consent("approvals".into()), &answer)
            .unwrap()
    );
    assert_eq!(super::snapshot_without_lease(after.store()), before);
}
