use super::*;
use crate::agent_move::{
    self, Cut,
    tests::{AGENT, migrated, populate},
};
use crate::replacement_stop::{self, RETURN_ACTOR, RETURN_REASON};

const ALPHA: &str = "f-alpha";
const BETA: &str = "f-beta";
const CUT: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const NEXT: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const REMINDER: &str = "remind-at_0011223344556677";

fn fixture() -> Connection {
    let conn = migrated();
    populate(&conn);
    conn
}

fn facts(location: Location, holder: Option<&str>, cut: Option<&str>) -> LocationFacts {
    LocationFacts {
        location,
        holder: holder.map(str::to_owned),
        cut_id: cut.map(str::to_owned),
        moving: false,
    }
}

fn apply_row(conn: &mut Connection, facts: LocationFacts, now: i64) -> Applied {
    let before = snapshot(conn, AGENT).unwrap();
    let tx = conn.transaction().unwrap();
    let applied = apply(
        &tx,
        AGENT,
        &before,
        &facts,
        false,
        now,
        &SchedulerConfig::default(),
    )
    .unwrap();
    tx.commit().unwrap();
    applied
}

fn here_row(conn: &mut Connection, epoch: u64) -> Applied {
    apply_row(conn, facts(Location::Here(epoch), None, None), 100_000)
}

fn away_row(conn: &mut Connection, epoch: u64, holder: Option<&str>, now: i64) {
    apply_row(conn, facts(Location::Elsewhere(epoch), holder, None), now);
}

fn paused(conn: &Connection, flow: &str) -> bool {
    replacement_stop::read(conn, flow)
        .unwrap()
        .is_some_and(|stop| stop.returned_without_data)
}

fn disabled(conn: &Connection, flow: &str) -> (Option<String>, Option<String>, Option<i64>) {
    conn.query_row(
        "SELECT disabled_by,disabled_reason,disabled_at FROM flows WHERE flow_id=?1",
        [flow],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    )
    .unwrap()
}

fn checkpoint(tx: &Transaction, cut_id: &str, side: &str, step: &str, now: i64) {
    agent_move::save_cut(
        tx,
        &Cut {
            cut_id: cut_id.into(),
            agent: Some(AGENT.into()),
            side: side.into(),
            step: step.into(),
            refs: serde_json::json!([]),
            session_ref: None,
            end_offset: None,
            digest: None,
            fingerprint: Some(agent_move::fingerprint(tx, AGENT).unwrap()),
            dropped: None,
        },
        now,
    )
    .unwrap();
}

fn release(conn: &mut Connection, cut: &str, now: i64) {
    let tx = conn.transaction().unwrap();
    checkpoint(&tx, cut, "source", "exported", now);
    agent_move::release(&tx, AGENT, cut, "pine", now).unwrap();
    let mut cut = agent_move::cut(&tx, cut).unwrap().unwrap();
    cut.step = "released".into();
    agent_move::save_cut(&tx, &cut, now).unwrap();
    tx.commit().unwrap();
}

#[test]
fn departure_uses_the_fresh_holder_and_epoch_without_stopping_or_touching_copies() {
    let mut conn = fixture();
    here_row(&mut conn, 50);
    away_row(&mut conn, 3, None, 100);
    let first = hold(&conn, AGENT).unwrap().unwrap();
    assert!(matches!(&first, Hold::Moved { cut_id, .. } if cut_id == "residence:3"));
    assert_eq!(holder_box(&first), None);
    away_row(&mut conn, 3, Some("pine"), 101);
    let named = hold(&conn, AGENT).unwrap().unwrap();
    assert_eq!(holder_box(&named), Some("pine"));
    let count = conn.total_changes();
    away_row(&mut conn, 3, None, 102);
    away_row(&mut conn, 3, Some("pine"), 103);
    assert_eq!(conn.total_changes(), count);
    assert_eq!(disabled(&conn, ALPHA), (None, None, None));
    assert!(!crate::packages::removed(&conn, ALPHA).unwrap());
    assert!(agent_move::flow_held(&conn, ALPHA).unwrap());
    assert_eq!(agent_move::queued_events(&conn, AGENT).unwrap(), 1);
    conn.execute(
        "UPDATE template_instances SET expires_at=150 WHERE flow_id=?1",
        [REMINDER],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO event_receipts(flow_id,subject,event_key,notice,state,received_at)
         VALUES (?1,'m.ev','k2','{}','backlog',100)",
        [REMINDER],
    )
    .unwrap();
    assert_eq!(here_row(&mut conn, 3), Applied::HoldEnded);
    assert_eq!(
        disabled(&conn, ALPHA),
        (
            Some(RETURN_ACTOR.into()),
            Some(RETURN_REASON.into()),
            Some(100_000)
        )
    );
    assert_eq!(
        disabled(&conn, BETA),
        (
            Some("operator:operator".into()),
            Some("paused".into()),
            Some(30)
        )
    );
    assert!(paused(&conn, ALPHA));
    assert!(!paused(&conn, REMINDER));
    assert!(!agent_move::flow_held(&conn, ALPHA).unwrap());
    assert_eq!(agent_move::queued_events(&conn, AGENT).unwrap(), 0);
    assert_eq!(
        residence_epoch::read(&conn, AGENT).unwrap().unwrap().epoch,
        3
    );
}

#[test]
fn a_fonso_that_only_rested_here_goes_on_without_a_resume() {
    for cut in [None, Some(CUT)] {
        let mut conn = fixture();
        apply_row(&mut conn, facts(Location::Here(7), None, cut), 100);
        apply_row(&mut conn, facts(Location::Elsewhere(7), None, cut), 200);
        assert!(agent_move::flow_held(&conn, ALPHA).unwrap());
        assert_eq!(
            apply_row(&mut conn, facts(Location::Here(7), None, cut), 300),
            Applied::HoldEnded
        );
        assert!(!agent_move::flow_held(&conn, ALPHA).unwrap());
        assert!(!paused(&conn, ALPHA));
        assert_eq!(disabled(&conn, ALPHA), (None, None, None));
        // The queued event waited and can still be delivered.
        assert_eq!(agent_move::queued_events(&conn, AGENT).unwrap(), 1);
        // A real absence still waits for the person.
        apply_row(&mut conn, facts(Location::Elsewhere(8), None, cut), 400);
        apply_row(&mut conn, facts(Location::Here(9), None, cut), 500);
        assert!(paused(&conn, ALPHA));
    }
}

#[test]
fn no_hold_only_pauses_for_a_missed_round_trip() {
    for (old, new, cut, pauses) in [
        (50, 3, None, false),
        (1, 2, None, false),
        (1, 3, None, true),
        (1, 2, Some(CUT), true),
    ] {
        let mut conn = fixture();
        here_row(&mut conn, old);
        apply_row(&mut conn, facts(Location::Here(new), None, cut), 100_000);
        assert_eq!(paused(&conn, ALPHA), pauses, "{old} to {new}, cut {cut:?}");
        assert_eq!(
            residence_epoch::read(&conn, AGENT).unwrap().unwrap().epoch,
            new
        );
    }
}

#[test]
fn release_recovers_the_original_stops_but_not_earlier_removals() {
    let mut conn = fixture();
    here_row(&mut conn, 1);
    conn.execute(
        "UPDATE flows SET removed=1,removed_by='operator',removed_at=43 WHERE flow_id=?1",
        [BETA],
    )
    .unwrap();
    release(&mut conn, CUT, 200);
    release(&mut conn, NEXT, 201);
    assert!(crate::packages::removed(&conn, ALPHA).unwrap());
    assert_eq!(here_row(&mut conn, 1), Applied::Settled);
    away_row(&mut conn, 2, Some("pine"), 202);
    assert_eq!(here_row(&mut conn, 1), Applied::HoldEnded);
    assert!(!crate::packages::removed(&conn, ALPHA).unwrap());
    assert!(paused(&conn, ALPHA));
    assert!(crate::packages::removed(&conn, BETA).unwrap());
    assert_eq!(agent_move::local(&conn, AGENT).unwrap(), Local::AtCut);
    assert!(
        crate::packages::removed(&conn, REMINDER).unwrap(),
        "unapproved instance"
    );

    conn.execute(
        "UPDATE flows SET removed=1,removed_by='operator',removed_at=100001 WHERE flow_id=?1",
        [ALPHA],
    )
    .unwrap();
    release(&mut conn, CUT, 100_002);
    apply_row(&mut conn, facts(Location::Here(4), None, None), 100_003);
    assert!(crate::packages::removed(&conn, ALPHA).unwrap());
    assert!(crate::packages::removed(&conn, BETA).unwrap());
}

#[test]
fn archive_and_imported_rows_respect_move_checkpoints() {
    let mut conn = fixture();
    here_row(&mut conn, 50);
    apply_row(
        &mut conn,
        facts(Location::Archived("file".into()), None, None),
        200,
    );
    let held = hold(&conn, AGENT).unwrap().unwrap();
    assert!(is_archived_hold(&held));
    assert_eq!(holder_box(&held), None);

    let tx = conn.transaction().unwrap();
    checkpoint(&tx, CUT, "receiver", "imported", 201);
    tx.commit().unwrap();
    apply_row(&mut conn, facts(Location::Here(51), None, Some(CUT)), 202);
    assert_eq!(hold(&conn, AGENT).unwrap(), Some(held));
    assert!(!paused(&conn, ALPHA));
    assert_eq!(
        residence_epoch::read(&conn, AGENT).unwrap().unwrap().epoch,
        50
    );
    assert_eq!(here_row(&mut conn, 3), Applied::HoldEnded);
    assert!(paused(&conn, ALPHA));
}

#[test]
fn abort_mark_survives_departure_only_if_the_row_names_the_aborted_cut() {
    for (departure_cut, back, pause) in [
        (Some(CUT), 12, false),
        (None, 12, true),
        (Some(CUT), 9, true),
    ] {
        let mut conn = fixture();
        here_row(&mut conn, 10);
        let tx = conn.transaction().unwrap();
        agent_move::freeze(&tx, AGENT, CUT, 200).unwrap().unwrap();
        checkpoint(&tx, CUT, "source", "exported", 200);
        tx.commit().unwrap();
        assert_eq!(here_row(&mut conn, 11), Applied::Settled);
        let tx = conn.transaction().unwrap();
        agent_move::abort_freeze(&tx, AGENT, CUT, 201, &SchedulerConfig::default()).unwrap();
        checkpoint(&tx, CUT, "source", "aborted", 201);
        tx.commit().unwrap();
        assert!(
            residence_epoch::read(&conn, AGENT)
                .unwrap()
                .unwrap()
                .move_returned
        );
        apply_row(
            &mut conn,
            facts(Location::Elsewhere(11), Some("pine"), departure_cut),
            202,
        );
        assert_eq!(here_row(&mut conn, back), Applied::HoldEnded);
        assert_eq!(paused(&conn, ALPHA), pause);
        assert!(
            !residence_epoch::read(&conn, AGENT)
                .unwrap()
                .unwrap()
                .move_returned
        );
    }
}

#[test]
fn move_operations_preserve_the_residence_hold_until_successful_activation() {
    let mut conn = fixture();
    conn.execute_batch("DELETE FROM run_calls; DELETE FROM run_history; DELETE FROM kv")
        .unwrap();
    let encoded = agent_move::encode(&conn, AGENT, CUT).unwrap().unwrap();
    away_row(&mut conn, 1, None, 100);
    let held = hold(&conn, AGENT).unwrap();
    let tx = conn.transaction().unwrap();
    agent_move::freeze(&tx, AGENT, CUT, 200).unwrap().unwrap();
    checkpoint(&tx, CUT, "source", "prepared", 200);
    assert_eq!(hold(&tx, AGENT).unwrap(), held);
    assert_eq!(
        agent_move::encode(&tx, AGENT, CUT).unwrap().unwrap(),
        encoded
    );
    tx.commit().unwrap();
    assert_eq!(here_row(&mut conn, 2), Applied::Settled);
    assert_eq!(hold(&conn, AGENT).unwrap(), held);
    let tx = conn.transaction().unwrap();
    agent_move::abort_freeze(&tx, AGENT, CUT, 201, &SchedulerConfig::default()).unwrap();
    checkpoint(&tx, CUT, "source", "aborted", 201);
    assert_eq!(hold(&tx, AGENT).unwrap(), held);
    assert_eq!(residence_epoch::read(&tx, AGENT).unwrap(), None);
    let empty = agent_move::stream::Staged {
        agent: AGENT.into(),
        cut_id: NEXT.into(),
        counts: Default::default(),
        records: vec![],
    };
    agent_move::activate(&tx, AGENT, NEXT, &empty, 202)
        .unwrap()
        .unwrap();
    assert_eq!(hold(&tx, AGENT).unwrap(), None);
    assert!(!crate::packages::removed(&tx, ALPHA).unwrap());
    assert!(!crate::packages::removed(&tx, BETA).unwrap());
}

#[test]
fn late_answers_do_not_apply_after_a_checkpoint_or_while_agent_data_is_active() {
    let mut conn = fixture();
    let before = snapshot(&conn, AGENT).unwrap();
    let away = facts(Location::Elsewhere(8), None, None);
    let tx = conn.transaction().unwrap();
    assert_eq!(
        apply(
            &tx,
            AGENT,
            &before,
            &away,
            true,
            200,
            &SchedulerConfig::default()
        )
        .unwrap(),
        Applied::Outdated
    );
    checkpoint(&tx, CUT, "receiver", "imported", 200);
    assert_eq!(
        apply(
            &tx,
            AGENT,
            &before,
            &away,
            false,
            200,
            &SchedulerConfig::default()
        )
        .unwrap(),
        Applied::Outdated
    );
    assert_eq!(hold(&tx, AGENT).unwrap(), None);
}

#[test]
fn underlying_return_pause_survives_system_recovery_with_replacement_labels_winning() {
    let mut conn = fixture();
    conn.execute("UPDATE flows SET state='disabled',disabled_by='runtime',disabled_reason='saturation',disabled_at=30 WHERE flow_id=?1", [ALPHA]).unwrap();
    away_row(&mut conn, 1, None, 100);
    here_row(&mut conn, 2);
    assert_eq!(
        disabled(&conn, ALPHA),
        (Some("runtime".into()), Some("saturation".into()), Some(30))
    );
    assert!(paused(&conn, ALPHA));
    let tx = conn.transaction().unwrap();
    assert!(!crate::install::enable(&tx, ALPHA, 100_001).unwrap());
    assert_eq!(disabled(&tx, ALPHA).0.as_deref(), Some(RETURN_ACTOR));
    assert!(paused(&tx, ALPHA));
    crate::replacement::mark_copy(&tx, ALPHA, 100_002).unwrap();
    assert_eq!(
        disabled(&tx, ALPHA).0.as_deref(),
        Some(replacement_stop::ACTOR)
    );
    assert!(paused(&tx, ALPHA));
}
