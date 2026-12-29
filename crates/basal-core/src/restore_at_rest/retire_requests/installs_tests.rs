use std::{collections::BTreeMap, sync::Arc};

use basal_host::{DecisionPath, MockCatalog, consent::InstallKind, mock::MockHost};
use rusqlite::{Connection, Transaction, types::Value as SqlValue};
use serde_json::json;

use super::retire;
use crate::restore_at_rest::{
    Inputs,
    binding::{Evidence, load_binding},
    interrupted::tests::{Fixture, dump_entire_store},
    prepare,
    programs_tests::simulate_release,
};
use crate::{
    Clock, Config, Durability, NoHooks, Result, Runtime, Store, agent_move,
    agent_move::waiting::{self, CARD_ENDED, Due, Reason, WAITS_FOR_CARD},
    cards::{self, Filing},
};

mod combined;
mod fixtures;
mod retained;
use fixtures::{AGENT, ATTEMPT, CUT, KINDS, PROVIDER, VERSION, answer, old_id, seed, subject};

const NOW: i64 = 120_000;
type Row = BTreeMap<String, SqlValue>;
type TableRows = (String, Vec<Vec<SqlValue>>);

fn copied_store(name: &str, seed: impl FnOnce(&Transaction<'_>) -> Result<()>) -> (Fixture, Store) {
    let mut f = Fixture::new(name);
    f.store().write(seed).unwrap();
    prepare(
        f.store(),
        Inputs {
            run_id: "retire-install-transport",
            this_computer: true,
            restored_at_ms: 10_000,
            read_at_ms: 20_000,
        },
    )
    .unwrap();
    drop(f.take_reopened());
    let store = open(&f);
    (f, store)
}

fn open(f: &Fixture) -> Store {
    let store = Store::open_serving(f.root().join("core.db"), Durability::throwaway()).unwrap();
    store.set_clock(Clock::manual(NOW));
    store
}

fn retire_held(tx: &Transaction<'_>) -> Result<()> {
    let Evidence::Held(binding) = load_binding(tx)? else {
        panic!("expected a held binding")
    };
    retire(tx, &binding)
}

fn rows(conn: &Connection, table: &str) -> Result<Vec<Row>> {
    let mut stmt = conn.prepare(&format!("SELECT * FROM {table} ORDER BY rowid"))?;
    let columns = stmt.column_names().map(str::to_owned).collect::<Vec<_>>();
    Ok(stmt
        .query_map([], |row| {
            columns
                .iter()
                .enumerate()
                .map(|(index, column)| Ok((column.clone(), row.get(index)?)))
                .collect()
        })?
        .collect::<rusqlite::Result<_>>()?)
}

fn snapshot(store: &Store, table: &str) -> Vec<Row> {
    store.read(|conn| rows(conn, table)).unwrap()
}

#[track_caller]
fn assert_unchanged(expected: &[TableRows], current: &[TableRows], except: &[&str]) {
    assert_eq!(expected.len(), current.len());
    for ((table, before), (after_table, after)) in expected.iter().zip(current) {
        assert_eq!(table, after_table);
        if !except.contains(&table.as_str()) {
            assert_eq!(before, after, "{table}");
        }
    }
}

fn without_startup_bookkeeping(mut snapshot: Vec<TableRows>) -> Vec<TableRows> {
    for (table, rows) in &mut snapshot {
        if table == "meta" {
            // Opening the run log and loading the schedule zone data update these records.
            rows.retain(|row| {
                !matches!(&row[0], SqlValue::Text(key) if matches!(key.as_str(), "gc_floor" | "log_epoch" | "log_hwm" | "schedule_zone_data"))
            });
        }
    }
    snapshot
}

fn set(row: &mut Row, column: &str, value: SqlValue) {
    *row.get_mut(column).unwrap() = value;
}

fn text(value: &str) -> SqlValue {
    SqlValue::Text(value.into())
}

fn expect_retired_cards(kind: InstallKind, mut expected: Vec<Row>, current: Vec<Row>) {
    for row in &mut expected {
        set(row, "provider", SqlValue::Null);
        if kind == InstallKind::Flow {
            for column in ["retry_at", "retry_failures", "checked_at"] {
                set(row, column, SqlValue::Null);
            }
        }
        if row["state"] == text("pending") {
            set(row, "state", text("refused"));
            set(row, "decided_by", text("basal"));
            set(row, "decided_at", SqlValue::Integer(NOW));
            set(row, "rejected_reason", text("backup_restored"));
            for column in [
                "request",
                "statements",
                "statements_expires_at_ms",
                "disposition",
            ] {
                set(row, column, SqlValue::Null);
            }
            if row["sending"] == SqlValue::Integer(1) {
                set(row, "send_result", text("unknown"));
            }
            set(row, "sending", SqlValue::Integer(0));
        }
        // These are current Catalog attempts with an active installed version
        // in the fixture. The three historical attempts have no matching intent.
        if kind == InstallKind::CatalogCopy
            && [
                "unfiled", "prepared", "filed", "sending", "lost", "declined", "keys",
            ]
            .iter()
            .any(|case| row["flow_id"] == text(&subject(kind, case)))
        {
            set(row, "disposition", text("backup_restored:2"));
        }
    }
    assert_eq!(expected.len(), current.len());
    for (expected, current) in expected.iter().zip(&current) {
        assert_eq!(current, expected, "{kind:?}, {:?}", expected["card_id"]);
    }
}

fn expect_replaced_ids(
    store: &Store,
    kind: InstallKind,
    table: &str,
    key: &str,
    mut expected: Vec<Row>,
) -> Vec<String> {
    let current = snapshot(store, table);
    assert_eq!(expected.len(), current.len());
    let mut ids = Vec::new();
    let mut minted = vec!["unfiled", "prepared", "filed", "sending", "lost"];
    if kind == InstallKind::Flow {
        minted.push("keys");
    }
    for (before, after) in expected.iter_mut().zip(&current) {
        if minted
            .iter()
            .any(|case| before[key] == text(&subject(kind, case)))
        {
            let SqlValue::Text(id) = &after["install_id"] else {
                panic!("missing replacement id")
            };
            assert_ne!(
                before["install_id"], after["install_id"],
                "{:?}",
                before[key]
            );
            assert_eq!(id.len(), 32);
            assert!(id.bytes().all(|b| b.is_ascii_hexdigit()));
            ids.push(id.clone());
            set(before, "install_id", text(id));
        }
        assert_eq!(after, before, "{table}, {:?}", before[key]);
    }
    ids
}

#[test]
fn retires_pending_install_attempts_but_preserves_history_and_unrelated_state() {
    let (_f, store) = copied_store("retire-install-transport", seed);
    let before = dump_entire_store(&store);
    let cards = KINDS.map(|kind| snapshot(&store, cards::table(kind).0));
    let installs = snapshot(&store, "installs");
    let packages = snapshot(&store, "package_approvals");

    store.write(retire_held).unwrap();
    for (kind, expected) in KINDS.into_iter().zip(cards) {
        expect_retired_cards(kind, expected, snapshot(&store, cards::table(kind).0));
    }
    let mut replacements =
        expect_replaced_ids(&store, InstallKind::Flow, "installs", "flow_id", installs);
    replacements.extend(expect_replaced_ids(
        &store,
        InstallKind::Package,
        "package_approvals",
        "package",
        packages,
    ));
    replacements.sort();
    assert_eq!(
        crate::restore_at_rest::origin_tests::proofs(&store),
        replacements
    );

    let after = dump_entire_store(&store);
    assert_unchanged(
        &before,
        &after,
        &[
            "install_cards",
            "package_cards",
            "catalog_copy_cards",
            "installs",
            "local_install_ids",
            "package_approvals",
        ],
    );
    store
        .write(|tx| {
            let changes = tx.total_changes();
            retire_held(tx)?;
            assert_eq!(tx.total_changes(), changes);
            Ok(())
        })
        .unwrap();
    assert_unchanged(&after, &dump_entire_store(&store), &[]);
}

#[test]
fn marks_only_the_last_nonapproved_attempt_of_each_current_catalog_intent() {
    let (_f, store) = copied_store("retire-catalog-winners", |tx| {
        tx.execute_batch(
            "UPDATE catalog_generation SET committed=1, acked=1, committed_id='synthetic-generation';
             INSERT INTO catalog_copies(flow_id,package,agent_id,intent,intent_seq,first_use_code,update_version)
               VALUES ('versioned','versioned','agent','on',2,'kept',2),
                      ('revoked','revoked','agent','on',2,NULL,NULL),
                      ('inactive','inactive','agent','on',2,NULL,NULL),
                      ('approved','approved','agent','on',2,NULL,NULL);
             INSERT INTO catalog_installs(package,version,code_hash,manifest,script,item_id,incarnation,state_epoch,op_kinds,generation,installed,revoked_at)
               SELECT package,3,zeroblob(32),'{}','return 1',package,'fixture',1,'[]',1,
                      package <> 'inactive',CASE package WHEN 'revoked' THEN 5 END FROM catalog_copies;
             INSERT INTO catalog_copy_cards(flow_id,version,attempt,card_id,origin,code_hash,install_id,
                 intent_seq,state,created_at,disposition,rejected_reason,answer_error,answer_error_at)
               SELECT flow_id,2,6,flow_id || '-older','ensure',zeroblob(32),flow_id || '-older',
                      2,'declined',1,NULL,'declined','saved_error',2 FROM catalog_copies;
             INSERT INTO catalog_copy_cards(flow_id,version,attempt,card_id,origin,code_hash,install_id,
                 intent_seq,state,created_at,disposition,rejected_reason,answer_error,answer_error_at)
               SELECT flow_id,1,1,flow_id || '-winner','ensure',zeroblob(32),flow_id || '-winner',
                      2,CASE flow_id WHEN 'approved' THEN 'approved' ELSE 'withdrawn' END,
                      1,'late_approval','original_cause','saved_error',2 FROM catalog_copies;
             INSERT INTO catalog_copy_cards(flow_id,version,attempt,card_id,origin,code_hash,install_id,
                 intent_seq,state,created_at)
               VALUES ('versioned',3,1,'old-intent','ensure',zeroblob(32),'old-intent',1,'stale',1);",
        )?;
        Ok(())
    });
    let before = dump_entire_store(&store);
    let mut expected = snapshot(&store, "catalog_copy_cards");
    for row in &mut expected {
        let SqlValue::Text(card) = &row["card_id"] else {
            panic!("expected a Catalog card id");
        };
        let mark = match card.as_str() {
            "versioned-winner" => "backup_restored:3",
            "revoked-winner" | "inactive-winner" => "backup_restored",
            _ => continue,
        };
        set(row, "disposition", text(mark));
    }
    store.write(retire_held).unwrap();
    assert_eq!(snapshot(&store, "catalog_copy_cards"), expected);
    assert_unchanged(&before, &dump_entire_store(&store), &["catalog_copy_cards"]);
}

#[test]
fn retire_held_scrubs_local_catalog_cutover_reason() {
    let reason = crate::catalog_copy_cards::SUPERSEDED_FOR_CHECK;
    let (_f, store) = copied_store("retire-catalog-cutover", |tx| {
        tx.execute(
            "INSERT INTO catalog_copy_cards(flow_id,version,attempt,card_id,origin,code_hash,install_id,
                intent_seq,state,created_at,disposition,rejected_reason)
             VALUES ('copy',2,1,'cutoff','update',zeroblob(32),'cutoff',1,'superseded',10,NULL,?1),
                    ('copy',2,2,'answered','update',zeroblob(32),'answered',1,'stale',10,'late_approval',?1),
                    ('copy',2,3,'other','update',zeroblob(32),'other',1,'superseded',10,NULL,'another_reason')",
            [reason],
        )?;
        Ok(())
    });
    let before = dump_entire_store(&store);
    let mut expected = snapshot(&store, "catalog_copy_cards");
    for row in &mut expected {
        if row["rejected_reason"] == text(reason) {
            set(row, "rejected_reason", SqlValue::Null);
        }
    }
    store.write(retire_held).unwrap();
    assert_eq!(snapshot(&store, "catalog_copy_cards"), expected);
    assert_unchanged(&before, &dump_entire_store(&store), &["catalog_copy_cards"]);
}

#[test]
fn retiring_the_move_preserves_the_card_reason_and_stops_the_unfiled_request() {
    let (_folder, store) = copied_store("retired-arrival", fixtures::seed_moved_waits);
    store
        .write(|tx| {
            retire_held(tx)?;
            crate::restore_at_rest::moved::retire(tx)?;
            let rows = waiting::list(tx, None, NOW)?;
            assert_eq!(rows.len(), 2);
            assert_eq!(rows[0].reason.code, CARD_ENDED);
            assert_eq!(rows[1].reason.code, waiting::NOT_CHECKED);
            assert!(rows.iter().all(|row| row.due == Due::Never));
            assert!(waiting::untold(tx, NOW)?.is_empty());
            Ok(())
        })
        .unwrap();
}

#[test]
fn retirement_ends_the_exact_moved_flow_card_without_inventing_one() {
    let (f, store) = copied_store("retired-moved-flow", fixtures::seed_moved_waits);
    let before = store.read(|conn| waiting::list(conn, None, NOW)).unwrap();
    assert_eq!(before[0].reason.code, WAITS_FOR_CARD);
    assert_eq!(before[1].flow_id, "flow-no-card");
    assert_eq!(before[1].due, Due::Now);
    let waits = snapshot(&store, "agent_move_pending");
    let decisions = snapshot(&store, "decision_cards");
    store.write(retire_held).unwrap();

    let cards = snapshot(&store, "install_cards");
    assert_eq!(cards.len(), 1);
    assert_eq!(cards[0]["flow_id"], text("flow-filed"));
    assert_eq!(cards[0]["version"], SqlValue::Integer(VERSION.into()));
    assert_eq!(cards[0]["state"], text("refused"));
    assert_eq!(cards[0]["rejected_reason"], text("backup_restored"));
    assert_eq!(cards[0]["provider"], SqlValue::Null);
    assert_eq!(snapshot(&store, "agent_move_pending"), waits);
    assert_eq!(snapshot(&store, "decision_cards"), decisions);

    simulate_release(&store);
    drop(store);
    let rt = Runtime::new(
        Arc::new(open(&f)),
        Arc::new(MockHost::new()),
        Arc::new(MockCatalog::standard()),
        Arc::new(NoHooks),
        None,
        Config {
            clock: Clock::manual(NOW),
            ..Config::default()
        },
    )
    .unwrap();
    let after = rt.waiting_after_move().unwrap();
    assert_eq!(after[0].reason, Reason::new(CARD_ENDED, None));
    assert_eq!(after[0].due, Due::Never);
    assert!(!rt.still_to_ask(&before[0]).unwrap());
    assert!(rt.still_to_ask(&before[1]).unwrap());
    assert_eq!(
        rt.store()
            .read(|conn| waiting::unasked(conn, &after[0].flow_id, VERSION, &after[0].code_hash))
            .unwrap(),
        Some(false),
        "an explicit install can still submit the version"
    );

    rt.store()
        .write(|tx| {
            tx.execute(
                "UPDATE install_cards SET rejected_reason='other_refusal'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    assert!(
        rt.still_to_ask(&before[0]).unwrap(),
        "other refusals remain eligible"
    );
}

#[test]
fn copied_install_transport_is_inert_after_restart_and_lift_but_new_requests_can_file() {
    let (f, store) = copied_store("recover-retired-install-transport", seed);
    store.write(retire_held).unwrap();
    simulate_release(&store);
    let before = dump_entire_store(&store);
    drop(store);

    let host = Arc::new(MockHost::new());
    let rt = Runtime::new(
        Arc::new(open(&f)),
        host.clone(),
        Arc::new(MockCatalog::standard()),
        Arc::new(NoHooks),
        None,
        Config {
            clock: Clock::manual(NOW),
            ..Config::default()
        },
    )
    .unwrap();
    let path = DecisionPath::Consent(PROVIDER.into());
    let late = answer(InstallKind::CatalogCopy, "withdrawn", false);
    assert!(
        !rt.catalog_answer_may_need_cleanup(PROVIDER, &late.elicitation_id)
            .unwrap()
    );
    assert!(!rt.answer_install_on(&path, &late).unwrap());
    for kind in KINDS {
        assert!(
            !rt.answer_install_on(&path, &answer(kind, "filed", false))
                .unwrap()
        );
        assert!(
            !rt.answer_install_on(&path, &answer(kind, "lost", true))
                .unwrap()
        );
        assert!(
            !rt.expire_install_on(&path, &answer(kind, "withdrawn", false).elicitation_id)
                .unwrap()
        );
        assert_eq!(
            rt.provider_with_unconfirmed_card(kind, &subject(kind, "lost"), VERSION)
                .unwrap(),
            None
        );
    }
    rt.recover_unprepared_install_attempts().unwrap();
    let restarted = dump_entire_store(rt.store());
    // Reopening advances the serving lease and replaces the run log segments.
    assert_unchanged(
        &without_startup_bookkeeping(before),
        &without_startup_bookkeeping(restarted.clone()),
        &["cortexkit_fence", "run_log_segments"],
    );

    rt.store()
        .write(|tx| agent_move::lift(tx, AGENT, CUT, NOW))
        .unwrap();
    rt.store()
        .write(|tx| cards::ask_again_after_restore(tx, Some(PROVIDER), None))
        .unwrap();
    rt.replace_expired_flow_attempts(|_| true).unwrap();
    rt.replace_expired_catalog_attempts(|_| true).unwrap();
    assert!(rt.restored_cards_to_send().unwrap().is_empty());
    assert!(rt.flow_card_renewals_to_file().unwrap().is_empty());
    assert!(rt.catalog_cards_to_file().unwrap().is_empty());
    let after = dump_entire_store(rt.store());
    assert!(
        after
            .iter()
            .find(|(table, _)| table == "agent_move_holds")
            .unwrap()
            .1
            .is_empty()
    );
    assert_unchanged(&restarted, &after, &["agent_move_holds"]);
    assert!(host.builtin_sends().is_empty());
    assert_eq!(host.total_sends(), 0);

    // The due poll may finish the copied wait, but must not use its answer.
    let mut outbox = snapshot(rt.store(), "outbox");
    let mut waits = 0;
    for row in &mut outbox {
        if row["kind"] == text("secret.flow_install_status") {
            assert_eq!(row["delivered_at"], SqlValue::Null);
            set(row, "delivered_at", SqlValue::Integer(NOW));
            waits += 1;
        }
    }
    assert_eq!(waits, 2);
    rt.poll_flow_install_keys().unwrap();
    assert_eq!(snapshot(rt.store(), "outbox"), outbox);
    assert_unchanged(&after, &dump_entire_store(rt.store()), &["outbox"]);
    assert!(host.builtin_sends().is_empty());
    assert_eq!(host.total_sends(), 0);

    use crate::agent_move::restored_use::{State, tests::assert_mark};
    assert_mark(&rt, AGENT, State::Unused);
    for (kind, case, origin, expected) in [
        (
            InstallKind::Package,
            "filed",
            cards::FilingOrigin::Basal,
            State::Unused,
        ),
        (
            InstallKind::Flow,
            "keys",
            cards::FilingOrigin::LocalRequest { author: AGENT },
            State::Used,
        ),
    ] {
        let subject = subject(kind, case);
        let Filing::Send(fresh) = rt
            .begin_install_filing(kind, &subject, VERSION, PROVIDER, &json!({}), origin)
            .unwrap()
        else {
            panic!("the explicit request should file a new attempt")
        };
        assert_eq!(fresh.attempt, ATTEMPT + 1);
        assert_mark(&rt, AGENT, expected);
        assert_ne!(fresh.install_id, old_id(kind, case));
        assert!(fresh.request.is_none());
        let request = json!({"dedup_key": format!("new-{subject}"), "binding": {"attempt": fresh.attempt, "install_id": fresh.install_id}});
        assert!(rt.store_install_request(&fresh, &request, &[]).unwrap());
        assert!(rt.mark_install_sending(&fresh).unwrap().is_some());
        assert!(
            !rt.finish_install_send(&fresh, &Ok(format!("new-request-{subject}")))
                .unwrap()
        );
        let Filing::Filed(filed) = rt.install_filing(kind, &subject, VERSION).unwrap() else {
            panic!("the provider receipt should confirm the fresh filing")
        };
        assert_eq!(
            (filed.attempt, filed.install_id),
            (fresh.attempt, fresh.install_id)
        );
    }
    assert_eq!(snapshot(rt.store(), "outbox"), outbox);
}
