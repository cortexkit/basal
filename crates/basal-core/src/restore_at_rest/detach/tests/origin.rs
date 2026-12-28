use super::*;
use crate::restore_at_rest::{
    FinishDecision, FinishOutcome, ReleaseChoice, origin_tests::revokes, review,
};

const ARCHIVE_CUT: &str = "fixture-archive-cut";

fn archived_removal() -> (TestRuntime, String) {
    let f = TestRuntime::new();
    for agent in [ARCHIVED, SERVING] {
        f.catalog.add_agent(agent);
    }
    let rt = &f.rt;
    catalog(rt, 1, Some(1));
    let answer = file_answer(rt, &ensure(rt, ARCHIVED));
    assert!(
        rt.answer_install_on(
            &basal_host::DecisionPath::Consent("cingulate".into()),
            &answer
        )
        .unwrap()
    );
    rt.store()
        .write(|tx| {
            agent_move::freeze(tx, ARCHIVED, ARCHIVE_CUT, 2)?.unwrap();
            agent_move::archive(tx, ARCHIVED, ARCHIVE_CUT, "archive-id", 3)?;
            Ok(())
        })
        .unwrap();
    catalog(rt, 2, None);
    let id = rt
        .store()
        .read(|conn| {
            Ok(conn.query_row(
                "SELECT serving_install_id FROM catalog_copies
                 WHERE flow_id=?1 AND detach_deferred='archived' AND serving_had_statements=1",
                [instance_id(PACKAGE, ARCHIVED)],
                |row| row.get::<_, String>(0),
            )?)
        })
        .unwrap();
    assert!(revokes(rt.store()).is_empty());
    (f, id)
}

fn finish_and_reopen(store: Store) -> Store {
    store.set_clock(crate::Clock::manual(RELEASE_AT));
    let snapshot = review::read_store(&store).unwrap().unwrap();
    let findings = review::cleared(&snapshot);
    let review::Join::Review(review) = snapshot.join(&findings).unwrap() else {
        panic!("expected a current restore review");
    };
    assert!(matches!(
        crate::restore_at_rest::finish(
            &store,
            "restored-detach",
            FinishDecision::Reviewed {
                review_id: review.review_id(),
                choice: ReleaseChoice::KeepAllOff,
                findings: &findings,
            },
        )
        .unwrap(),
        FinishOutcome::Recorded { .. }
    ));
    reopen_store(store)
}

fn reopen_store(store: Store) -> Store {
    let path = store
        .read(|conn| Ok(conn.path().unwrap().to_owned()))
        .unwrap();
    drop(store);
    let store = Store::open_serving(path, Durability::throwaway()).unwrap();
    assert!(matches!(store.restore_hold(), crate::RestoreHold::Absent));
    store
}

fn reopen_archive(store: &Store) -> crate::Result<bool> {
    store.write(|tx| agent_move::reopen(tx, ARCHIVED, ARCHIVE_CUT, RELEASE_AT))
}

fn assert_detached(store: &Store) {
    store.read(|conn| {
        assert_eq!(count(conn, "SELECT count(*) FROM flows WHERE removed=1 AND removed_by='catalog' AND approved_version IS NULL"), 1);
        assert_eq!(count(conn, "SELECT count(*) FROM catalog_copies WHERE intent='off' AND detach_deferred IS NULL AND detach_generation IS NULL AND serving_install_id IS NULL"), 1);
        assert!(agent_move::hold(conn, ARCHIVED)?.is_none());
        Ok(())
    }).unwrap();
}

#[test]
fn restored_archive_detaches_keyed_copy_without_revoking_copied_id() {
    let (source, id) = archived_removal();
    let ordinary = source.rt.store();
    let restored = finish_and_reopen(stage(ordinary));
    assert!(revokes(&restored).is_empty());

    // Both branches detach the same copy; only the ordinary store owns the old ID.
    assert!(reopen_archive(ordinary).unwrap());
    assert_detached(ordinary);
    assert_eq!(revokes(ordinary), [id]);

    assert!(reopen_archive(&restored).unwrap());
    assert_detached(&restored);
    assert_eq!(revokes(&restored), Vec::<String>::new());
}

#[test]
fn restored_archive_proof_lookup_error_rolls_back_keyed_detach() {
    let (source, _) = archived_removal();
    let store = finish_and_reopen(stage(source.rt.store()));
    // Opening the store must not recreate a table from a recorded migration.
    store
        .write(|tx| Ok(tx.execute_batch("DROP TABLE local_install_ids")?))
        .unwrap();
    let store = reopen_store(store);
    let tables = ["flows", "catalog_copies", "agent_move_holds", "outbox"];
    let before = store.read(|conn| Ok(rows(conn, &tables))).unwrap();
    let error = reopen_archive(&store).unwrap_err();
    assert!(
        matches!(error, CoreError::Store(message) if message.contains("no such table: local_install_ids"))
    );
    assert_eq!(store.read(|conn| Ok(rows(conn, &tables))).unwrap(), before);
}
