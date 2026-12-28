use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use basal_host::{identity_watch::AgentIdentity, transport::WireError};
use serde_json::{Value, json};

use super::*;
use crate::{
    Clock, Durability, Store, agent_move,
    codemode::store::insert_run,
    restore_at_rest::{
        FinishDecision, FinishOutcome, Inputs, Summary,
        barriers::{held_runtime, runtime},
        finish,
        interrupted::tests::{Fixture, dump, new_program},
        prepare, programs,
    },
};

const INPUTS: Inputs<'static> = Inputs {
    run_id: "confirm-restore-homes",
    this_computer: true,
    restored_at_ms: 10_000,
    read_at_ms: 20_000,
};

type Reply = std::result::Result<Value, WireError>;

struct Script<F>(F);

impl<F: Fn(&str, Value) -> Reply + Send + Sync> Transport for Script<F> {
    fn catalog(&self) -> Reply {
        panic!("unexpected Catalog read")
    }

    fn management(&self, _: &str, _: &str, _: Value) -> Reply {
        panic!("unexpected unbounded read")
    }

    fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Reply {
        panic!("unexpected tool call")
    }

    fn management_with_timeout(&self, module: &str, op: &str, params: Value, _: Duration) -> Reply {
        assert_eq!(module, "entorhinal");
        (self.0)(op, params)
    }
}

fn no_reads(_: &str, _: Value) -> Reply {
    panic!("unexpected home read")
}

fn claim(owner: &str, epoch: u64) -> Value {
    json!({"agent_id":owner,"known":true,"stale":false,"status":"held_here","epoch":epoch})
}

fn answering(owners: &[&str], reply: Value) -> impl Transport {
    let expected = json!({"agentIds": owners});
    Script(move |op: &str, params: Value| {
        assert_eq!(op, "agent.where_many");
        assert_eq!(params, expected);
        Ok(reply.clone())
    })
}

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(60)
}

fn staged(name: &str, owners: &[&str]) -> Fixture {
    staged_with(name, owners, |_| Ok(()))
}

fn staged_with(
    name: &str,
    owners: &[&str],
    seed: impl FnOnce(&rusqlite::Transaction<'_>) -> Result<()>,
) -> Fixture {
    let mut f = Fixture::new(name);
    f.store()
        .write(|tx| {
            for owner in owners {
                tx.execute(
                    "INSERT INTO flows(flow_id,owner,state,disabled_by,created_at)
                 VALUES (?1,?1,'disabled','operator:person',1)",
                    [owner],
                )?;
            }
            seed(tx)
        })
        .unwrap();
    prepare(f.store(), INPUTS).unwrap();
    drop(f.take_reopened());
    f
}

fn commit_finish(rt: &Runtime) {
    rt.store().set_clock(Clock::manual(INPUTS.read_at_ms));
    assert_eq!(
        finish(rt.store(), INPUTS.run_id, FinishDecision::NoReview).unwrap(),
        FinishOutcome::Recorded { receipt: None },
    );
}

fn open(f: &Fixture, serving: bool) -> Runtime {
    let path = f.root().join("core.db");
    let open = if serving {
        Store::open_serving
    } else {
        Store::open
    };
    runtime(
        Arc::new(open(path, Durability::throwaway()).unwrap()),
        false,
    )
}

fn released(name: &str, owners: &[&str]) -> (Fixture, Runtime) {
    let f = staged(name, owners);
    commit_finish(&held_runtime(&f));
    let rt = open(&f, true);
    (f, rt)
}

fn wakes(rt: &Runtime) -> Arc<AtomicUsize> {
    let count = Arc::new(AtomicUsize::new(0));
    let listener = count.clone();
    rt.on_work(Arc::new(move || {
        listener.fetch_add(1, Ordering::SeqCst);
    }));
    count
}

fn waits(rt: &Runtime) -> Vec<(String, String)> {
    rt.store()
        .read(|c| {
            Ok(c.prepare(
                "SELECT substr(key,length('restore.home.wait:')+1),value
                      FROM meta WHERE key GLOB 'restore.home.wait:*' ORDER BY key",
            )?
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<rusqlite::Result<_>>()?)
        })
        .unwrap()
}

fn run_page(rt: &Runtime, homes: &dyn Transport, cleared: usize, remaining: bool) {
    assert_eq!(
        rt.refresh_restored_homes(homes, deadline(), None).unwrap(),
        HomeWaitRefresh::Page {
            cleared,
            next_position: None,
            remaining
        }
    );
}

#[test]
fn a_pristine_runtime_returns_an_empty_page_without_store_work() {
    let mut f = Fixture::new("refresh-pristine");
    drop(f.take_reopened());
    let rt = open(&f, true);
    let reads = rt.store().burst_reads_for_test();
    let writes = rt.store().write_transactions_for_test();
    let wakes = wakes(&rt);
    run_page(&rt, &Script(no_reads), 0, false);
    assert_eq!(rt.store().burst_reads_for_test(), reads);
    assert_eq!(rt.store().write_transactions_for_test(), writes);
    assert_eq!(wakes.load(Ordering::SeqCst), 0);

    rt.stop_for_recovery();
    assert_eq!(
        rt.refresh_restored_homes(&Script(no_reads), deadline(), None)
            .unwrap(),
        HomeWaitRefresh::NotServing,
    );
    assert_eq!(rt.store().burst_reads_for_test(), reads);
    assert_eq!(rt.store().write_transactions_for_test(), writes);
}

#[test]
fn unresolved_reads_skip_the_copied_program_scan_but_clearing_detects_damage() {
    let f = staged_with("refresh-copied-programs", &["owner"], |tx| {
        for i in 1..=128 {
            assert!(insert_run(
                tx,
                &new_program(&format!("copied-{i:03}"), 1),
                None
            )?);
        }
        Ok(())
    });
    commit_finish(&held_runtime(&f));
    let rt = open(&f, true);
    let scans = programs::FINGERPRINT_READS.get();
    let writes = rt.store().write_transactions_for_test();
    let wakes = wakes(&rt);

    let mut away = claim("owner", 1);
    away["status"] = json!("held_elsewhere");
    run_page(
        &rt,
        &answering(&["owner"], json!({"agents":[away]})),
        0,
        true,
    );
    assert_eq!(programs::FINGERPRINT_READS.get(), scans);
    assert_eq!(rt.store().write_transactions_for_test(), writes);

    // Keep the count unchanged so validation must detect a changed ID.
    let homes = Script(|op: &str, params: Value| {
        assert_eq!(op, "agent.where_many");
        assert_eq!(params, json!({"agentIds":["owner"]}));
        rt.store()
            .write(|tx| {
                assert_eq!(
                    tx.execute(
                        "UPDATE restored_programs SET run_id='damaged' WHERE run_id='copied-001'",
                        []
                    )?,
                    1
                );
                Ok(())
            })
            .unwrap();
        Ok(json!({"agents":[claim("owner", 1)]}))
    });
    assert!(matches!(
        rt.refresh_restored_homes(&homes, deadline(), None),
        Err(crate::CoreError::Corrupt(reason)) if reason.contains("restored_programs does not match"),
    ));
    assert_eq!(programs::FINGERPRINT_READS.get(), scans + 1);
    assert_eq!(waits(&rt), [("owner".into(), INPUTS.run_id.into())]);
    assert_eq!(wakes.load(Ordering::SeqCst), 0);
}

#[test]
fn only_the_reopened_serving_handle_can_clear_without_enabling() {
    let f = staged("refresh-serving", &["owner"]);
    let submitter = held_runtime(&f);
    commit_finish(&submitter);
    let requests = AtomicUsize::new(0);
    let homes = Script(|op: &str, params: Value| {
        requests.fetch_add(1, Ordering::SeqCst);
        assert_eq!(op, "agent.where_many");
        assert_eq!(params, json!({"agentIds":["owner"]}));
        Ok(json!({"agents":[claim("owner", 1)]}))
    });
    let not_serving = |rt: &Runtime| {
        let writes = rt.store().write_transactions_for_test();
        let wakes = wakes(rt);
        assert_eq!(
            rt.refresh_restored_homes(&homes, deadline(), None).unwrap(),
            HomeWaitRefresh::NotServing
        );
        assert_eq!(requests.load(Ordering::SeqCst), 0);
        assert_eq!(rt.store().write_transactions_for_test(), writes);
        assert_eq!(wakes.load(Ordering::SeqCst), 0);
        assert_eq!(waits(rt), [("owner".into(), INPUTS.run_id.into())]);
    };
    not_serving(&submitter);
    drop(submitter);
    not_serving(&open(&f, false));

    let rt = open(&f, true);
    let writes = rt.store().write_transactions_for_test();
    let wakes = wakes(&rt);
    let tables = [
        "flows",
        "schedules",
        "schedule_fires",
        "event_receipts",
        "decision_cards",
        "install_cards",
        "outbox",
    ];
    let unchanged = || {
        rt.store()
            .read(|conn| Ok(tables.map(|table| dump(conn, table))))
            .unwrap()
    };
    let before = unchanged();
    run_page(&rt, &homes, 1, false);
    assert_eq!(wakes.load(Ordering::SeqCst), 1);
    assert_eq!(requests.load(Ordering::SeqCst), 1);
    assert_eq!(rt.store().write_transactions_for_test(), writes + 1);
    assert_eq!(unchanged(), before);
    assert!(waits(&rt).is_empty());
    drop(rt);
    let rt = open(&f, true);
    let writes = rt.store().write_transactions_for_test();
    run_page(&rt, &Script(no_reads), 0, false);
    assert_eq!(rt.store().write_transactions_for_test(), writes);
}

#[test]
fn invalid_rows_are_isolated_but_invalid_batch_ids_reject_the_batch() {
    let (_f, rt) = released("refresh-mixed", &["a", "b"]);
    let wakes = wakes(&rt);
    let writes = rt.store().write_transactions_for_test();
    for reply in [
        json!({"agents":[claim("a", 2),claim("a", 2)]}),
        json!({"agents":[claim("a", 2),claim("unrequested", 2)]}),
        json!({"agents":[claim("a", 2),{}]}),
        json!({"wrong-array":[claim("a", 2)]}),
    ] {
        run_page(&rt, &answering(&["a", "b"], reply), 0, true);
        assert_eq!(waits(&rt).len(), 2);
    }
    assert_eq!(rt.store().write_transactions_for_test(), writes);
    assert_eq!(wakes.load(Ordering::SeqCst), 0);

    let mut bad_epoch = claim("b", 2);
    bad_epoch["epoch"] = json!("2");
    run_page(
        &rt,
        &answering(&["a", "b"], json!({"agents":[claim("a", 2),bad_epoch]})),
        1,
        true,
    );
    assert_eq!(waits(&rt), [("b".into(), INPUTS.run_id.into())]);
    assert_eq!(rt.store().write_transactions_for_test(), writes + 1);
    assert_eq!(wakes.load(Ordering::SeqCst), 1);
}

fn numbered_owners() -> Vec<String> {
    (0..65).map(|i| format!("owner-{i:02}")).collect()
}

#[test]
fn two_pages_reach_the_tail_and_expired_pages_get_another_turn() {
    let owners = numbered_owners();
    let owners: Vec<&str> = owners.iter().map(String::as_str).collect();
    let (_f, rt) = released("refresh-fair", &owners);
    let wakes = wakes(&rt);
    let writes = rt.store().write_transactions_for_test();

    let HomeWaitRefresh::Page {
        cleared: 0,
        next_position: Some(after),
        remaining: true,
    } = rt
        .refresh_restored_homes(&Script(no_reads), Instant::now(), None)
        .unwrap()
    else {
        panic!("the expired page must still advance");
    };
    let tail = answering(&owners[64..], json!({"agents":[]}));
    assert_eq!(
        rt.refresh_restored_homes(&tail, deadline(), Some(&after))
            .unwrap(),
        HomeWaitRefresh::Page {
            cleared: 0,
            next_position: None,
            remaining: true
        }
    );

    let prefix = answering(&owners[..64], json!({"agents":[]}));
    assert_eq!(
        rt.refresh_restored_homes(&prefix, deadline(), None)
            .unwrap(),
        HomeWaitRefresh::Page {
            cleared: 0,
            next_position: Some(after.clone()),
            remaining: true
        }
    );
    assert_eq!(rt.store().write_transactions_for_test(), writes);
    assert_eq!(wakes.load(Ordering::SeqCst), 0);

    let positive = answering(&owners[64..], json!({"agents":[claim(owners[64], 9)]}));
    assert_eq!(
        rt.refresh_restored_homes(&positive, deadline(), Some(&after))
            .unwrap(),
        HomeWaitRefresh::Page {
            cleared: 1,
            next_position: None,
            remaining: true
        }
    );
    assert_eq!(waits(&rt).len(), 64);
    assert_eq!(rt.store().write_transactions_for_test(), writes + 1);
    assert_eq!(wakes.load(Ordering::SeqCst), 1);

    // Exactly one full page wraps without visiting a separate empty page.
    run_page(&rt, &prefix, 0, true);
}

#[test]
fn remaining_ignores_retirement_across_the_whole_prefix() {
    let owners = numbered_owners();
    let owners: Vec<&str> = owners.iter().map(String::as_str).collect();
    let (_f, rt) = released("refresh-retired-page", &owners);
    for owner in &owners[..64] {
        rt.observe_agent_identity(owner, AgentIdentity::Retired)
            .unwrap();
    }
    let writes = rt.store().write_transactions_for_test();
    let HomeWaitRefresh::Page {
        cleared: 0,
        next_position: Some(after),
        remaining: true,
    } = rt
        .refresh_restored_homes(&Script(no_reads), deadline(), None)
        .unwrap()
    else {
        panic!("a live owner waits after the retired page");
    };
    assert_eq!(rt.store().write_transactions_for_test(), writes);
    rt.observe_agent_identity(owners[64], AgentIdentity::Retired)
        .unwrap();
    let writes = rt.store().write_transactions_for_test();
    assert_eq!(
        rt.refresh_restored_homes(&Script(no_reads), deadline(), None)
            .unwrap(),
        HomeWaitRefresh::Page {
            cleared: 0,
            next_position: Some(after.clone()),
            remaining: false
        }
    );
    assert_eq!(
        rt.refresh_restored_homes(&Script(no_reads), deadline(), Some(&after))
            .unwrap(),
        HomeWaitRefresh::Page {
            cleared: 0,
            next_position: None,
            remaining: false
        }
    );
    assert_eq!(rt.store().write_transactions_for_test(), writes);
}

#[test]
fn only_a_fresh_local_claim_or_disabled_sharing_clears_the_wait() {
    let (_f, rt) = released("refresh-affirmative", &["owner"]);
    let writes = rt.store().write_transactions_for_test();
    let wakes = wakes(&rt);
    run_page(
        &rt,
        &Script(|_: &str, _: Value| Err(WireError::TimedOut("offline".into()))),
        0,
        true,
    );
    for (field, value) in [
        ("stale", json!(true)),
        ("known", json!(false)),
        ("status", json!("held_elsewhere")),
    ] {
        let mut row = claim("owner", 2);
        row[field] = value;
        run_page(
            &rt,
            &answering(&["owner"], json!({"agents":[row]})),
            0,
            true,
        );
    }
    let unclaimed = |sharing: &'static str| {
        Script(move |op: &str, params: Value| {
            Ok(match op {
                "agent.where_many" => {
                    assert_eq!(params, json!({"agentIds":["owner"]}));
                    json!({"agents":[{"agent_id":"owner","known":true,"stale":false,"status":"unclaimed","epoch":0,"holder":null}]})
                }
                "identity_log.status" => json!({"state":sharing}),
                _ => panic!("unexpected {op}"),
            })
        })
    };
    run_page(&rt, &unclaimed("enabled"), 0, true);
    assert_eq!(rt.store().write_transactions_for_test(), writes);
    assert_eq!(wakes.load(Ordering::SeqCst), 0);
    run_page(&rt, &unclaimed("disabled"), 1, false);
    assert_eq!(rt.store().write_transactions_for_test(), writes + 1);
    assert_eq!(wakes.load(Ordering::SeqCst), 1);
}

#[test]
fn retirement_during_a_positive_read_keeps_the_wait_without_a_wake() {
    let (_f, rt) = released("refresh-retired-race", &["owner"]);
    let wakes = wakes(&rt);
    let homes = Script(|op: &str, params: Value| {
        assert_eq!(op, "agent.where_many");
        assert_eq!(params, json!({"agentIds":["owner"]}));
        rt.observe_agent_identity("owner", AgentIdentity::Retired)
            .unwrap();
        Ok(json!({"agents":[claim("owner", 1)]}))
    });
    run_page(&rt, &homes, 0, false);
    assert_eq!(waits(&rt), [("owner".into(), INPUTS.run_id.into())]);
    assert_eq!(wakes.load(Ordering::SeqCst), 0);
    run_page(&rt, &Script(no_reads), 0, false);
}

#[test]
fn a_positive_read_does_not_change_a_move_that_arrived_during_lookup() {
    let (_f, rt) = released("refresh-move-race", &["owner"]);
    let wakes = wakes(&rt);
    let homes = Script(|op: &str, _: Value| {
        assert_eq!(op, "agent.where_many");
        rt.store()
            .write(|tx| {
                let staged = agent_move::Staged {
                    agent: "owner".into(),
                    cut_id: "arrival".into(),
                    counts: Default::default(),
                    records: vec![],
                };
                agent_move::activate_for_arrival(
                    tx,
                    "owner",
                    "arrival",
                    &staged,
                    INPUTS.read_at_ms,
                    agent_move::ArrivalKind::DirectMove,
                )?
                .unwrap();
                Ok(())
            })
            .unwrap();
        Ok(json!({"agents":[claim("owner", 1)]}))
    });
    run_page(&rt, &homes, 0, false);
    assert!(waits(&rt).is_empty());
    assert_eq!(wakes.load(Ordering::SeqCst), 0);
    rt.store()
        .read(|c| {
            assert_eq!(
                c.query_row(
                    "SELECT removed_by FROM flows WHERE flow_id='owner'",
                    [],
                    |r| r.get::<_, String>(0)
                )?,
                "moved:replaced"
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn a_second_backup_during_lookup_does_not_inherit_the_old_confirmation() {
    let (f, rt) = released("refresh-backup-race", &["owner"]);
    let next = Inputs {
        run_id: "new-backup",
        ..INPUTS
    };
    let wakes = wakes(&rt);
    let homes = Script(|op: &str, _: Value| {
        assert_eq!(op, "agent.where_many");
        prepare(rt.store(), next).unwrap();
        Ok(json!({"agents":[claim("owner", 1)]}))
    });
    assert_eq!(
        rt.refresh_restored_homes(&homes, deadline(), None).unwrap(),
        HomeWaitRefresh::NotServing
    );
    assert_eq!(wakes.load(Ordering::SeqCst), 0);
    drop(rt);
    let held = held_runtime(&f);
    assert_eq!(
        finish(held.store(), next.run_id, FinishDecision::NoReview).unwrap(),
        FinishOutcome::Recorded { receipt: None }
    );
    drop(held);
    let reopened = open(&f, true);
    assert_eq!(waits(&reopened), [("owner".into(), next.run_id.into())]);
}

#[test]
fn the_writer_rechecks_both_the_wait_value_and_the_durable_release() {
    let f = staged("refresh-durable-fence", &["owner"]);
    let held = held_runtime(&f);
    let crate::RestoreHold::Held(summary) = held.store().restore_hold() else {
        panic!("expected a held restore");
    };
    commit_finish(&held);
    drop(held);
    let rt = open(&f, true);
    let wakes = wakes(&rt);
    let change_wait = |run: &str| {
        rt.store()
            .write(|tx| {
                tx.execute(
                    "UPDATE meta SET value=?1 WHERE key='restore.home.wait:owner'",
                    [run],
                )?;
                Ok(())
            })
            .unwrap()
    };
    let homes = Script(|_: &str, _: Value| {
        change_wait("changed-wait");
        Ok(json!({"agents":[claim("owner", 1)]}))
    });
    run_page(&rt, &homes, 0, true);
    assert_eq!(waits(&rt), [("owner".into(), "changed-wait".into())]);

    change_wait(INPUTS.run_id);
    // Leave the runtime's serving state and the old wait unchanged so this
    // check depends on re-reading the durable release.
    let second = Summary {
        run_id: "updated-release".into(),
        ..(*summary).clone()
    };
    let homes = Script(|_: &str, _: Value| {
        rt.store()
            .write(|tx| {
                let id = rt.store().store_id();
                programs::ProgramExclusions::save_held(tx, &second, Some(id))?;
                programs::ProgramExclusions::load(tx)?
                    .unwrap()
                    .save_release(tx, id, programs::ReleaseResult::NoReviewNeeded {})
            })
            .unwrap();
        Ok(json!({"agents":[claim("owner", 1)]}))
    });
    run_page(&rt, &homes, 0, true);
    assert_eq!(waits(&rt), [("owner".into(), INPUTS.run_id.into())]);
    assert_eq!(wakes.load(Ordering::SeqCst), 0);
}

#[test]
fn page_uses_an_index_range_for_the_cursor() {
    let (_f, rt) = released("refresh-plan", &[]);
    rt.store()
        .read(|conn| {
            let plan = conn
                .prepare(&format!("EXPLAIN QUERY PLAN {PAGE_SQL}"))?
                .query_map(
                    params!["restore.home.wait:owner-63", END, PREFIX, PAGE_LIMIT],
                    |r| r.get::<_, String>(3),
                )?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert!(
                plan.iter().any(|line| line.starts_with("SEARCH m USING ")
                    && line.ends_with("(key>? AND key<?)")),
                "{plan:?}"
            );
            Ok(())
        })
        .unwrap();
}
