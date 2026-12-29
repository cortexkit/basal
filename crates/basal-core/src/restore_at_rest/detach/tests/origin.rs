use super::*;
use crate::restore_at_rest::{
    FinishDecision, FinishOutcome, ReleaseChoice,
    origin_tests::{proofs, revokes},
    review,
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
    let path = store
        .read(|conn| Ok(conn.path().unwrap().to_owned()))
        .unwrap();
    // Damage after open must roll back the detach. The next open must
    // refuse this layout before it could try the same operation again.
    store
        .write(|tx| Ok(tx.execute_batch("DROP TABLE local_install_ids")?))
        .unwrap();
    let tables = ["flows", "catalog_copies", "agent_move_holds", "outbox"];
    let before = store.read(|conn| Ok(rows(conn, &tables))).unwrap();
    let error = reopen_archive(&store).unwrap_err();
    assert!(
        matches!(error, CoreError::Store(message) if message.contains("no such table: local_install_ids"))
    );
    assert_eq!(store.read(|conn| Ok(rows(conn, &tables))).unwrap(), before);
    drop(store);
    assert!(matches!(
        Store::open_serving(&path, Durability::throwaway()),
        Err(CoreError::Corrupt(message)) if message.contains("Undo layout for local_install_ids")
    ));
    let conn =
        rusqlite::Connection::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap();
    assert!(!crate::store::has_table(&conn, "local_install_ids").unwrap());
}

fn pending_update(rt: &Runtime, version: u32) -> (String, String) {
    rt.store().read(|conn| {
        Ok(conn.query_row(
            "SELECT card_id,install_id FROM catalog_copy_cards WHERE flow_id=?1 AND version=?2 AND state='pending'",
            params![instance_id(PACKAGE, SERVING), version],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?)
    }).unwrap()
}

fn serving_id(rt: &Runtime) -> String {
    rt.store().read(|conn| {
        Ok(conn.query_row(
            "SELECT serving_install_id FROM catalog_copies WHERE flow_id=?1 AND serving_had_statements=1",
            [instance_id(PACKAGE, SERVING)],
            |r| r.get(0),
        )?)
    }).unwrap()
}

fn update_and_remove_keyed_copy(rt: &Runtime, copied: &str, restored: bool) {
    let store = rt.store();
    let path = basal_host::DecisionPath::Consent("cingulate".into());
    assert_eq!(serving_id(rt), copied);
    // Both stores retain the serving ID, but only the original issued it.
    let mut minted = if restored {
        Vec::new()
    } else {
        vec![copied.to_owned()]
    };
    assert_eq!(proofs(store), minted);

    catalog(rt, 2, Some(2));
    let (card, replacement) = pending_update(rt, 2);
    assert!(
        rt.answer_install_on(&path, &file_answer(rt, &card))
            .unwrap()
    );
    assert_eq!(serving_id(rt), replacement);
    let mut expected = Vec::new();
    if !restored {
        expected.push(copied.to_owned());
    }
    assert_eq!(revokes(store), expected);

    catalog(rt, 3, Some(3));
    let (card, declined) = pending_update(rt, 3);
    let mut answer = file_answer(rt, &card);
    answer.choice = InstallChoice::Declined;
    assert!(rt.answer_install_on(&path, &answer).unwrap());
    assert_eq!(
        store
            .read(|conn| crate::cards::catalog_card(conn, &card))
            .unwrap()
            .unwrap()
            .state,
        crate::cards::CardState::Declined
    );
    expected.push(declined.clone());
    assert_eq!(revokes(store), expected);

    catalog(rt, 4, Some(4));
    let (card, superseded) = pending_update(rt, 4);
    file_answer(rt, &card);
    store
        .write(|tx| crate::catalog_copy_cards::supersede_catalog_attempt(tx, &card, RELEASE_AT))
        .unwrap();
    expected.push(superseded.clone());
    assert_eq!(revokes(store), expected);
    assert_eq!(serving_id(rt), replacement);

    catalog(rt, 5, None);
    assert_detached(store);
    expected.push(replacement.clone());
    assert_eq!(revokes(store), expected);
    minted.extend([replacement, declined, superseded]);
    minted.sort();
    assert_eq!(proofs(store), minted);
}

#[test]
fn restored_catalog_replacement_and_cleanup_revoke_only_fresh_attempts() {
    let f = TestRuntime::new();
    f.catalog.add_agent(SERVING);
    let source = &f.rt;
    catalog(source, 1, Some(1));
    let answer = file_answer(source, &ensure(source, SERVING));
    assert!(
        source
            .answer_install_on(
                &basal_host::DecisionPath::Consent("cingulate".into()),
                &answer
            )
            .unwrap()
    );
    let copied = serving_id(source);
    let restored = finish_and_reopen(stage(source.store()));

    update_and_remove_keyed_copy(source, &copied, false);

    let rt = Runtime::new(
        Arc::new(restored),
        Arc::new(basal_host::mock::MockHost::new()),
        f.catalog.clone(),
        Arc::new(NoHooks),
        None,
        Config {
            clock: crate::Clock::manual(RELEASE_AT),
            ..Config::default()
        },
    )
    .unwrap();
    // The backup was released offline. Model the local check of the original
    // package before testing a later update and its permission cleanup.
    rt.store()
        .write(|tx| {
            assert_eq!(
                tx.execute(
                    "UPDATE catalog_installs SET awaiting_local_check=0
                     WHERE package=?1 AND version=1 AND installed=1 AND awaiting_local_check=1",
                    [PACKAGE],
                )?,
                1
            );
            Ok(())
        })
        .unwrap();
    crate::restore_at_rest::home_wait::refresh::tests::confirm_only_owner(&rt, SERVING);
    assert!(rt.catalog_cards_to_file().unwrap().is_empty());
    update_and_remove_keyed_copy(&rt, &copied, true);
}
