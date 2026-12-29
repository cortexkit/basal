use super::{ReplacementUse, use_mark};
use crate::clock::Clock;
use crate::restore_at_rest::{
    FinishDecision, FinishOutcome, Inputs, finish, interrupted::tests::Fixture, prepare,
};
use crate::{CoreError, Durability, Store};

pub(crate) const INPUTS: Inputs<'static> = Inputs {
    run_id: "replacement-use",
    this_computer: true,
    restored_at_ms: 10_000,
    read_at_ms: 20_000,
};

pub(crate) fn assert_use(store: &Store, expected: ReplacementUse) {
    assert_eq!(store.read(|conn| read_use(conn, INPUTS)).unwrap(), expected);
}

fn read_use(conn: &rusqlite::Connection, inputs: Inputs<'_>) -> crate::Result<ReplacementUse> {
    Ok(match use_mark::read_unused(conn)? {
        Some((run, at)) if run == inputs.run_id && at == inputs.restored_at_ms => {
            ReplacementUse::Unused
        }
        _ => ReplacementUse::Used,
    })
}

// Set up the use mark without pausing existing flows as preparation would.
pub(crate) fn seed_unused(store: &Store) {
    store
        .write(|tx| use_mark::prepare_in_tx(tx, INPUTS.run_id, INPUTS.restored_at_ms))
        .unwrap();
}

#[test]
fn durable_use_is_bound_to_new_preparation_and_never_resets_on_repeat() {
    let f = Fixture::new("durable-use-donor");
    let store = f.store();
    let summary = prepare(store, INPUTS).unwrap();
    assert_use(store, ReplacementUse::Unused);
    store.write(use_mark::mark_used_in_tx).unwrap();
    assert_eq!(prepare(store, INPUTS).unwrap(), summary);
    assert_use(store, ReplacementUse::Used);

    let later = Inputs {
        run_id: "second-replacement",
        restored_at_ms: INPUTS.restored_at_ms / 2,
        ..INPUTS
    };
    let aborted = rusqlite::Connection::open(f.root().join("core.db")).unwrap();
    aborted
        .execute_batch(
            "CREATE TRIGGER stop_preparation BEFORE UPDATE ON undo_use
             BEGIN SELECT RAISE(ABORT, 'cannot install unused mark'); END;",
        )
        .unwrap();
    assert!(matches!(
        prepare(store, later),
        Err(CoreError::Store(message)) if message.contains("cannot install unused mark")
    ));
    assert_eq!(prepare(store, INPUTS).unwrap(), summary);
    assert_use(store, ReplacementUse::Used);
    aborted
        .execute_batch("DROP TRIGGER stop_preparation")
        .unwrap();

    assert_eq!(prepare(store, later).unwrap().run_id, later.run_id);
    assert_eq!(
        store.read(|conn| read_use(conn, later)).unwrap(),
        ReplacementUse::Unused
    );
    assert_use(store, ReplacementUse::Used);
}

#[test]
fn durable_use_unused_survives_release_retention_and_clock_changes() {
    let mut f = Fixture::new("durable-use-unused");
    prepare(f.store(), INPUTS).unwrap();
    drop(f.take_reopened());
    let open = || Store::open_serving(f.root().join("core.db"), Durability::throwaway()).unwrap();
    let store = open();
    assert_use(&store, ReplacementUse::Unused);
    store.set_clock(Clock::manual(INPUTS.read_at_ms));
    assert!(matches!(
        finish(&store, INPUTS.run_id, FinishDecision::NoReview).unwrap(),
        FinishOutcome::Recorded { .. }
    ));
    assert_use(&store, ReplacementUse::Unused);
    drop(store);

    let store = open();
    store.set_clock(Clock::manual(1));
    crate::codemode::retention::sweep(&store, 100 * 24 * 60 * 60 * 1000).unwrap();
    assert_use(&store, ReplacementUse::Unused);
}

#[test]
fn durable_use_damage_is_not_unused_or_a_startup_error() {
    for sql in [
        "DELETE FROM undo_use",
        "UPDATE undo_use SET digest=zeroblob(32)",
        "UPDATE undo_use SET restored_at_ms=restored_at_ms+1",
        "UPDATE undo_use SET run_id='not-this-restore'",
    ] {
        let mut f = Fixture::new("durable-use-damage");
        prepare(f.store(), INPUTS).unwrap();
        f.store().write(|tx| Ok(tx.execute_batch(sql)?)).unwrap();
        drop(f.take_reopened());
        let store = Store::open_serving(f.root().join("core.db"), Durability::throwaway()).unwrap();
        assert_use(&store, ReplacementUse::Used);
        store.write(use_mark::mark_used_in_tx).unwrap();
        assert_use(&store, ReplacementUse::Used);
    }
    let db = rusqlite::Connection::open_in_memory().unwrap();
    assert!(
        read_use(&db, INPUTS).is_err(),
        "missing table is a read error"
    );
}

#[test]
fn durable_use_local_install_and_operator_card_decision() {
    use crate::{InstallRequest, cards::Decision, runtime_authorization_regressions::TestRuntime};
    use serde_json::json;

    let f = TestRuntime::new();
    let rt = &f.rt;
    let store = rt.store();
    let author = "local:direct";
    let request = InstallRequest {
        script: "return 1;".into(),
        manifest: json!({"id":"local-install","version":1,"purpose":"Test local installation.",
            "explanation":"An automation with a conventional schedule.",
            "trigger":{"schedule":{"interval":"1h"}}})
        .to_string(),
        author: author.into(),
        loop_override: false,
    };
    crate::agent_move::restored_use::tests::reset_marks(rt, &[author, "operator"]);
    seed_unused(store);
    let installed = rt.install(&request).unwrap();
    assert!(installed.new);
    assert_use(store, ReplacementUse::Used);
    seed_unused(store);
    let card = rt
        .record_card(&installed.flow_id, 1, &installed.code_hash, author, "{}")
        .unwrap();
    assert_use(store, ReplacementUse::Used);
    seed_unused(store);
    rt.decide_card(&card.card_id, Decision::Approve, "operator")
        .unwrap();
    assert_use(store, ReplacementUse::Used);
    seed_unused(store);
    rt.decide_card(&card.card_id, Decision::Approve, "operator")
        .unwrap();
    assert_use(store, ReplacementUse::Unused);
    for actor in [author, "operator"] {
        store
            .read(|conn| {
                use crate::agent_move::restored_use::{self, State};
                assert_eq!(restored_use::read(conn, actor)?, Some(State::Unused));
                Ok(())
            })
            .unwrap();
    }
}
