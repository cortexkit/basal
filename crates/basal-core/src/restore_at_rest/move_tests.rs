use super::{Inputs, interrupted::tests::Fixture, prepare};
use crate::agent_move::{self, Hold};

#[test]
fn unfinished_moves_end_without_reopening_a_completed_departure() {
    for this_computer in [true, false] {
        let fixture = Fixture::new("restore-interrupted-moves");
        let store = fixture.store();
        store.write(|tx| {
            tx.execute_batch(
                "INSERT INTO agent_move_holds VALUES
                    ('before','frozen','bare',NULL,1),
                    ('preparing','frozen','prepare',NULL,1),
                    ('sending','frozen','out',NULL,1),
                    ('away','moved','left','other',1),
                    ('saved','archived','archive','saved-file',1);
                 INSERT INTO agent_move_cuts(cut_id,agent_id,side,step,refs,session_ref,updated_at) VALUES
                    ('prepare','preparing','source','prepared','[]','a',1),
                    ('out','sending','source','exported','[]','b',1),
                    ('in','receiving','receiver','imported','[]','c',1),
                    ('left','away','source','released','[]','d',1),
                    ('archive','saved','source','released','[]','e',1),
                    ('active','here','receiver','activated','[]','f',1);
                 INSERT INTO agent_move_replies SELECT cut_id,'op','{}','{}' FROM agent_move_cuts;",
            )?;
            Ok(())
        }).unwrap();
        let inputs = Inputs {
            run_id: "restored",
            this_computer,
            restored_at_ms: 10_000,
            read_at_ms: 1,
        };
        let summary = prepare(store, inputs).unwrap();
        store
            .read(|conn| {
                for id in ["before", "preparing", "sending", "receiving"] {
                    assert_eq!(agent_move::hold(conn, id)?, None, "{id}");
                }
                for id in ["bare", "prepare", "out", "in"] {
                    let cut = agent_move::cut(conn, id)?.unwrap();
                    assert_eq!(cut.step, "aborted");
                    assert_eq!(cut.session_ref, None);
                    assert!(agent_move::recorded_reply(conn, id, "op")?.is_none());
                }
                for (id, step) in [
                    ("left", "released"),
                    ("archive", "released"),
                    ("active", "activated"),
                ] {
                    assert_eq!(agent_move::cut(conn, id)?.unwrap().step, step);
                    assert!(agent_move::recorded_reply(conn, id, "op")?.is_some());
                }
                assert!(matches!(
                    agent_move::hold(conn, "away")?,
                    Some(Hold::Moved { .. })
                ));
                assert!(matches!(
                    agent_move::hold(conn, "saved")?,
                    Some(Hold::Archived { .. })
                ));
                Ok(())
            })
            .unwrap();
        let writes = store.write_transactions_for_test();
        assert_eq!(prepare(store, inputs).unwrap(), summary);
        assert_eq!(store.write_transactions_for_test(), writes);
    }
}
