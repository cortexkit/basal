use std::{path::PathBuf, sync::Arc};

use basal_host::{MockCatalog, mock::MockHost};

use super::*;
use crate::{Actor, Config, Durability, NoHooks, Runtime, replacement_stop};

#[path = "replacement_cards_tests.rs"]
mod cards;
#[path = "replacement_restore_tests.rs"]
mod restore;
#[path = "replacement_runtime_tests.rs"]
mod runtime;

const NOW: i64 = 20_000;
const FLOW: &str = "normal";

struct Folder(PathBuf);

impl Folder {
    fn new(name: &str) -> Self {
        Self(crate::test_support::timestamp_scratch("replacement", name))
    }

    fn open(&self) -> Store {
        Store::open(self.0.join("core.db"), Durability::throwaway()).unwrap()
    }

    fn serving(&self) -> Store {
        Store::open_serving(self.0.join("core.db"), Durability::throwaway()).unwrap()
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        let result = std::fs::remove_dir_all(&self.0);
        if !std::thread::panicking() {
            result.unwrap();
        }
    }
}

fn exec(store: &Store, sql: &str) {
    store.write(|tx| Ok(tx.execute_batch(sql)?)).unwrap();
}

fn meta(store: &Store, key: &str) -> Option<String> {
    store
        .read(|conn| {
            Ok(conn
                .query_row("SELECT value FROM meta WHERE key=?1", [key], |r| r.get(0))
                .optional()?)
        })
        .unwrap()
}

fn count(store: &Store, sql: &str) -> i64 {
    store
        .read(|conn| Ok(conn.query_row(sql, [], |r| r.get(0))?))
        .unwrap()
}

fn decision(machine: &str, number: u64) -> ReplacementDecision {
    ReplacementDecision::from_registration(Some(machine), Some(number))
        .unwrap()
        .unwrap()
}

fn apply(
    store: &Store,
    decision: Option<&ReplacementDecision>,
    now: i64,
    writes: u64,
) -> Result<()> {
    let before = store.write_transactions_for_test();
    let result = store.apply_replacement(decision, now);
    assert_eq!(
        store.write_transactions_for_test() - before,
        writes,
        "{result:?}"
    );
    result
}

fn flow_stop(store: &Store, flow: &str) -> Option<(String, String, i64)> {
    store.read(|conn| {
        Ok(conn.query_row(
            "SELECT disabled_by,disabled_reason,disabled_at FROM flows WHERE flow_id=?1 AND state='disabled'",
            [flow], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        ).optional()?)
    }).unwrap()
}

fn key(store: &Store, flow: &str) -> Option<replacement_stop::Stop> {
    store
        .read(|conn| replacement_stop::read(conn, flow))
        .unwrap()
}

fn replacement_labels(at: i64) -> Option<(String, String, i64)> {
    Some((
        "operator:replacement".into(),
        "computer_replaced".into(),
        at,
    ))
}

fn start(store: Arc<Store>, clock: i64) -> Runtime {
    Runtime::new(
        store,
        Arc::new(MockHost::new()),
        Arc::new(MockCatalog::standard()),
        Arc::new(NoHooks),
        None,
        Config {
            clock: crate::Clock::manual(clock),
            ..Config::default()
        },
    )
    .unwrap()
}

#[test]
fn receipt_is_per_machine_and_only_a_new_number_opens_a_writer() {
    let folder = Folder::new("receipt");
    let store = Arc::new(folder.open());
    exec(
        &store,
        "INSERT INTO flows(flow_id,created_at,approved_version) VALUES ('normal',1,1)",
    );
    let a10 = decision("A", 10);
    let b1 = decision("B", 1);
    apply(&store, None, NOW, 0).unwrap();
    apply(&store, Some(&a10), NOW, 1).unwrap();
    assert_eq!(flow_stop(&store, FLOW), replacement_labels(NOW));
    let runtime = start(store.clone(), NOW);
    let operator = Actor::Operator("operator".into());
    assert!(runtime.enable_flow_as(FLOW, &operator).unwrap());
    drop(runtime);
    // Both the service number and the local clock went backwards.
    apply(&store, Some(&b1), NOW - 1, 1).unwrap();
    assert_eq!(flow_stop(&store, FLOW), replacement_labels(NOW - 1));
    let runtime = start(store.clone(), NOW);
    assert!(runtime.enable_flow_as(FLOW, &operator).unwrap());
    drop(runtime);
    drop(store);

    let store = folder.open();
    apply(&store, Some(&a10), NOW, 0).unwrap();
    apply(&store, Some(&decision("A", 9)), NOW, 0).unwrap();
    apply(&store, Some(&b1), NOW, 0).unwrap();
    let missing = ReplacementDecision::from_registration(Some("C"), None).unwrap();
    apply(&store, missing.as_ref(), NOW, 0).unwrap();
    assert_eq!(flow_stop(&store, FLOW), None);
    assert_eq!(key(&store, FLOW), None);
    apply(&store, Some(&decision("A", 11)), NOW - 2, 1).unwrap();
    assert_eq!(flow_stop(&store, FLOW), replacement_labels(NOW - 2));
    assert_eq!(key(&store, FLOW).unwrap().at_ms, NOW - 2);
}

#[test]
fn empty_store_saves_only_the_receipt_and_distinguishes_damaged_records() {
    let folder = Folder::new("empty");
    let store = folder.open();
    apply(&store, Some(&decision("A", u64::MAX)), NOW, 1).unwrap();
    assert_eq!(
        count(
            &store,
            "SELECT count(*) FROM meta WHERE key GLOB 'replacement*'"
        ),
        1
    );
    assert!(meta(&store, RECEIPT_KEY).is_some());
    drop(store);

    let store = folder.serving();
    apply(&store, Some(&decision("A", u64::MAX)), NOW, 0).unwrap();
    exec(
        &store,
        "INSERT INTO flows(flow_id,created_at) VALUES ('normal',1)",
    );
    for bad in [
        "{",
        r#"{"decisions":[],"unknown":true}"#,
        r#"{"decisions":[["A",10]]}"#,
        r#"{"decisions":[{"machine_id":"private-field-text","counts_again_ms":"private-field-text"}]}"#,
        r#"{"decisions":[{"machine_id":"A","counts_again_ms":1},{"machine_id":"A","counts_again_ms":2}]}"#,
    ] {
        store
            .write(|tx| {
                tx.execute(
                    "UPDATE meta SET value=?2 WHERE key=?1",
                    params![RECEIPT_KEY, bad],
                )?;
                Ok(())
            })
            .unwrap();
        apply(&store, None, NOW, 0).unwrap();
        let error = apply(&store, Some(&decision("A", 1)), NOW, 0).unwrap_err();
        assert!(!error.to_string().contains("private-field-text"));
        assert_eq!(meta(&store, RECEIPT_KEY).as_deref(), Some(bad));
    }
    exec(
        &store,
        "INSERT INTO meta(key,value) VALUES ('replacement.veto','[]')",
    );
    assert!(apply(&store, None, NOW, 0).is_err());
    assert!(apply(&store, Some(&decision("A", 1)), NOW, 0).is_err());
    assert_eq!(flow_stop(&store, FLOW), None);
    assert_eq!(key(&store, FLOW), None);
}

fn seed_copies_and_work(store: &Store) {
    exec(
        store,
        r#"INSERT INTO flows(flow_id,created_at,owner) VALUES
             ('normal',1,NULL),('archived',1,'AR'),('moving',1,'MV'),('bad-key',1,NULL);
           INSERT INTO flows(flow_id,created_at,state,disabled_by,disabled_reason,disabled_at) VALUES
             ('person',1,'disabled','operator:local-direct','paused',7),
             ('limit',1,'disabled','runtime','run_limit_saturated',7);
           INSERT INTO flows(flow_id,created_at,removed,removed_by) VALUES
             ('awaiting-ensure',1,1,NULL),('removed',1,1,'operator');
           INSERT INTO agent_move_holds VALUES ('AR','archived','archive','holder',2),
             ('MV','frozen','moving-cut',NULL,2);
           INSERT INTO catalog_copies(flow_id,package,agent_id,intent,intent_seq,removed_by) VALUES
             ('awaiting-ensure','pack','AW','on',1,NULL),('wish','pack','WI','on',1,NULL),
             ('removed','pack','RM','on',1,NULL),('off','pack','OF','off',1,NULL),
             ('withdrawn','pack','WD','on',1,'catalog');
           INSERT INTO schedules(flow_id,version,spec,state,anchor_ms,next_due_ms,updated_at)
             SELECT flow_id,1,'{"interval":"1h"}','active',0,1,1
             FROM flows WHERE flow_id IN ('normal','person','removed');
           INSERT INTO schedule_fires(flow_id,trigger_id,version,due_ms,payload,planned_at)
             SELECT flow_id,flow_id,1,1,'{}',1 FROM schedules;
           INSERT INTO event_receipts(flow_id,subject,event_key,notice,state,received_at)
             SELECT flow_id,'message','old','{}','backlog',1 FROM schedules;
           INSERT INTO trigger_inbox VALUES ('normal','already-admitted',0,'old-run',1);
           INSERT INTO meta(key,value) VALUES ('replacement_stop:bad-key','{'),
             ('replacement_stop:person','{"replacement":false,"donor_pause":true,"at_ms":5}');
           INSERT INTO agent_move_cuts(cut_id,side,step,refs,updated_at) VALUES
             ('arriving','receiver','imported','[]',99999),('fresh','receiver','activated','[]',1),
             ('source','source','prepared','[]',1);"#,
    );
    store
        .write(|tx| {
            use basal_host::DecisionContext;
            for id in ["normal", "limit"] {
                crate::decisions::record_auto_disable(
                    tx,
                    id,
                    &DecisionContext::Reenable {
                        disabled_at_ms: 7,
                        disabled_reason: basal_host::DisabledReason::RunLimitSaturated,
                        limit: 1,
                        window_ms: 60_000,
                        saturated_windows: 1,
                    },
                    7,
                )?;
            }
            Ok(())
        })
        .unwrap();
}

#[test]
fn stops_all_old_copies_and_discards_only_their_unadmitted_work() {
    let folder = Folder::new("copies");
    let store = folder.open();
    seed_copies_and_work(&store);
    apply(&store, Some(&decision("A", 10)), NOW, 1).unwrap();
    exec(
        &store,
        "INSERT INTO flows(flow_id,created_at) VALUES ('new',1)",
    );
    drop(store);

    let store = folder.serving();
    apply(&store, None, NOW + 1, 0).unwrap();
    for id in [FLOW, "archived", "moving", "awaiting-ensure", "bad-key"] {
        assert_eq!(flow_stop(&store, id), replacement_labels(NOW), "{id}");
        assert!(key(&store, id).unwrap().replacement, "{id}");
    }
    assert_eq!(
        meta(&store, "replacement_stop:bad-key").as_deref(),
        Some("{")
    );
    assert_eq!(
        flow_stop(&store, "person"),
        Some(("operator:local-direct".into(), "paused".into(), 7))
    );
    assert_eq!(
        flow_stop(&store, "limit"),
        Some(("runtime".into(), "run_limit_saturated".into(), 7))
    );
    assert_eq!(
        key(&store, "person"),
        Some(replacement_stop::Stop {
            replacement: true,
            donor_pause: true,
            returned_without_data: false,
            at_ms: 5,
        })
    );
    assert_eq!(key(&store, "wish").unwrap().at_ms, NOW);
    assert_eq!(
        count(&store, "SELECT count(*) FROM flows WHERE flow_id='wish'"),
        0
    );
    for id in ["removed", "new", "off", "withdrawn"] {
        assert_eq!(key(&store, id), None, "{id}");
    }
    assert_eq!(
        count(&store, "SELECT count(*) FROM flows WHERE removed=1"),
        2
    );
    assert_eq!(count(&store, "SELECT count(*) FROM agent_move_holds"), 2);
    assert_eq!(
        count(
            &store,
            "SELECT count(*) FROM schedules WHERE state='disabled' AND flow_id<>'removed'"
        ),
        2
    );
    assert_eq!(
        count(
            &store,
            "SELECT count(*) FROM schedule_fires WHERE flow_id<>'removed'"
        ),
        0
    );
    assert_eq!(
        count(
            &store,
            "SELECT count(*) FROM schedule_fires WHERE flow_id='removed'"
        ),
        1
    );
    assert_eq!(
        count(
            &store,
            "SELECT count(*) FROM event_receipts WHERE state='refused' AND event_key='old'"
        ),
        2
    );
    assert_eq!(
        count(
            &store,
            "SELECT count(*) FROM event_receipts WHERE state='backlog' AND flow_id='removed'"
        ),
        1
    );
    assert_eq!(
        count(
            &store,
            "SELECT count(*) FROM trigger_inbox WHERE run_id='old-run'"
        ),
        1
    );
    assert_eq!(
        count(
            &store,
            "SELECT count(*) FROM decision_cards WHERE flow_id='normal' AND state='open'"
        ),
        0
    );
    assert_eq!(
        count(
            &store,
            "SELECT count(*) FROM decision_cards WHERE flow_id='limit' AND state='open'"
        ),
        0
    );
    assert_eq!(
        meta(&store, "replacement_arrival:arriving"),
        Some(NOW.to_string())
    );
    assert_eq!(
        count(
            &store,
            "SELECT count(*) FROM meta WHERE key GLOB 'replacement_arrival:*'"
        ),
        1
    );
}

#[test]
fn failure_saving_receipt_rolls_back_copy_and_staged_work_changes() {
    let folder = Folder::new("rollback");
    let store = folder.open();
    seed_copies_and_work(&store);
    exec(
        &store,
        "CREATE TRIGGER reject_receipt BEFORE INSERT ON meta WHEN NEW.key='replacement.receipt'
         BEGIN SELECT RAISE(ABORT,'receipt write failed'); END;",
    );
    let error = apply(&store, Some(&decision("A", 10)), NOW, 1).unwrap_err();
    assert!(error.to_string().contains("receipt write failed"));
    drop(store);

    let store = folder.open();
    assert_eq!(meta(&store, RECEIPT_KEY), None);
    assert_eq!(meta(&store, "replacement_arrival:arriving"), None);
    assert_eq!(flow_stop(&store, FLOW), None);
    assert_eq!(key(&store, FLOW), None);
    assert_eq!(count(&store, "SELECT count(*) FROM schedule_fires"), 3);
    assert_eq!(
        count(
            &store,
            "SELECT count(*) FROM schedules WHERE state='active'"
        ),
        3
    );
    assert_eq!(
        count(
            &store,
            "SELECT count(*) FROM event_receipts WHERE state='backlog'"
        ),
        3
    );
    assert_eq!(
        count(
            &store,
            "SELECT count(*) FROM decision_cards WHERE state='open'"
        ),
        2
    );
}

#[test]
fn records_imported_cuts_even_before_any_flow_exists() {
    let folder = Folder::new("cut-only");
    let store = folder.open();
    exec(
        &store,
        "INSERT INTO agent_move_cuts(cut_id,side,step,refs,updated_at)
         VALUES ('arriving','receiver','imported','[]',99999)",
    );
    apply(&store, Some(&decision("A", 10)), NOW, 1).unwrap();
    apply(&store, Some(&decision("A", 11)), NOW - 1, 1).unwrap();
    assert_eq!(
        meta(&store, "replacement_arrival:arriving"),
        Some(NOW.to_string())
    );
    assert_eq!(count(&store, "SELECT count(*) FROM flows"), 0);
    assert_eq!(
        count(
            &store,
            "SELECT count(*) FROM agent_move_cuts WHERE step='imported'"
        ),
        1
    );
}
