use super::*;
use crate::{Durability, Store};
use std::{path::PathBuf, sync::Arc};

struct Fixture {
    store: Arc<Store>,
    root: PathBuf,
}
impl Fixture {
    fn new() -> Self {
        let root = crate::test_support::timestamp_scratch("run-retention", "chunks");
        let store = Arc::new(Store::open(root.join("store.db"), Durability::default()).unwrap());
        crate::run_cutover::Migration::new(
            store.clone(),
            root.join("run-log"),
            Arc::new(crate::NoHooks),
        )
        .run()
        .unwrap();
        store.write(|tx| {
            tx.execute("INSERT INTO run_snapshots(snapshot_id,flow_id,flow_version,code_hash,script,manifest) VALUES(1,'flow',1,zeroblob(32),'return 1','{}')", [])?;
            Ok(())
        }).unwrap();
        Self { store, root }
    }
    fn add(&self, id: &str, ended: i64) {
        self.store.write(|tx| add_run(tx, id, ended)).unwrap();
    }
    fn count(&self, table: &str) -> i64 {
        self.store
            .read(|c| Ok(c.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))?))
            .unwrap()
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

fn add_run(tx: &Transaction<'_>, id: &str, ended: i64) -> Result<()> {
    tx.execute("INSERT INTO run_history(run_id,flow_id,flow_version,trigger_id,trigger_kind,trigger,admitted_at,admit_seq,ended_at,state,result_size,call_counts,writes_sent,tokens_charged,cost_microusd,broken,activation_count,script_started,phase,deadline_exempt,history_lost,commit_seq,snapshot_id) VALUES(?1,'flow',1,?1,'schedule','{}',0,1,?2,'failed',0,'{}',0,0,0,0,1,1,'script',0,0,1,1)", params![id, ended])?;
    Ok(())
}

#[test]
fn bounded_multi_run_chunks_release_connection_and_cap_each_pass() {
    let f = Fixture::new();
    for n in 0..(BATCH + 5) {
        f.add(&format!("run-{n:03}"), 100);
    }
    let ids = f.store.read(|c| candidates(c, &START, 100, false)).unwrap();
    assert_eq!(ids.len(), 128);
    assert_eq!(RUN_CHUNK, 16);
    let mut sizes = Vec::new();
    let report = chunks(&ids, |chunk| {
        let result = f.store.write(|tx| prune_chunk(tx, chunk, 100, 200))?;
        sizes.push(result.pruned.len());
        // A second connection acquisition after every commit would deadlock if
        // chunk execution retained the store's single connection.
        f.store.read(|c| {
            assert!(c.is_autocommit());
            Ok(())
        })?;
        Ok(result)
    })
    .unwrap();
    assert_eq!(sizes, vec![16; 8]);
    assert_eq!(report.pruned.len(), 128);
    assert_eq!(f.count("run_history"), 5);
    assert_eq!(prune(&f.store, 200, 100).unwrap().pruned.len(), 5);
    assert_eq!(f.count("run_history"), 0);
    assert_eq!(f.count("run_snapshots"), 0);
}

#[test]
fn every_candidate_rechecks_cutoff_and_obligations_in_its_chunk() {
    let f = Fixture::new();
    for n in 0..35 {
        f.add(&format!("run-{n:03}"), 100);
    }
    let ids = f.store.read(|c| candidates(c, &START, 100, false)).unwrap();
    f.store.write(|tx| {
        // Change candidates in both chunks after the advisory scan. A single
        // fence on the first run of a chunk would miss these interior runs.
        for id in ["run-003", "run-019"] {
            tx.execute("UPDATE run_history SET ended_at=101 WHERE run_id=?1", [id])?;
        }
        for id in ["run-007", "run-023"] {
            tx.execute("INSERT INTO obligations(run_id,position,state,audit_at,detail) VALUES(?1,0,'unknown',50,'{}')", [id])?;
        }
        Ok(())
    }).unwrap();
    let report = chunks(&ids, |chunk| {
        f.store.write(|tx| prune_chunk(tx, chunk, 100, 200))
    })
    .unwrap();
    assert_eq!(report.pruned.len(), 31);
    assert_eq!(report.kept_unsettled, ["run-007", "run-023"]);
    assert_eq!(f.count("run_history"), 4);
    assert_eq!(f.count("run_snapshots"), 1);
}

#[test]
fn failed_chunk_rolls_back_all_its_runs_but_not_prior_chunks() {
    let f = Fixture::new();
    for n in 0..35 {
        f.add(&format!("run-{n:03}"), 100);
    }
    f.store.write(|tx| {
        tx.execute_batch("CREATE TRIGGER stop_prune BEFORE DELETE ON run_history WHEN old.run_id='run-018' BEGIN SELECT RAISE(ABORT,'injected retention failure'); END;")?;
        Ok(())
    }).unwrap();
    let error = prune(&f.store, 200, 100).unwrap_err();
    assert!(error.to_string().contains("injected retention failure"));
    // The first 16-run transaction committed. Even the first two successful
    // deletes of the failed second transaction must have been rolled back.
    assert_eq!(f.count("run_history"), 19);
    assert_eq!(f.count("tombstones"), 16);
}

#[test]
fn broca_acknowledgement_is_rechecked_and_wait_cleanup_precedes_identity_deletion() {
    let f = Fixture::new();
    f.add("broca", 100);
    let ids = f.store.read(|c| candidates(c, &START, 100, false)).unwrap();
    f.store.write(|tx| {
        tx.execute("INSERT INTO broca_calls VALUES('send','broca',0,'{\"acknowledged\":false}')", [])?;
        tx.execute("INSERT INTO broca_waits(send_id) VALUES('send')", [])?;
        tx.execute("INSERT INTO broca_wakes(send_id,event_key,kind,digest,received_at) VALUES('send','event','ended','digest',1)", [])?;
        Ok(())
    }).unwrap();
    let kept = chunks(&ids, |chunk| {
        f.store.write(|tx| prune_chunk(tx, chunk, 100, 200))
    })
    .unwrap();
    assert!(kept.pruned.is_empty());
    assert_eq!(kept.kept_unsettled, ["broca"]);
    f.store
        .write(|tx| {
            tx.execute(
                "UPDATE broca_calls SET snapshot='{\"acknowledged\":true}'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    assert_eq!(prune(&f.store, 200, 100).unwrap().pruned, ["broca"]);
    for table in [
        "broca_calls",
        "broca_waits",
        "broca_wakes",
        "run_identities",
        "run_snapshots",
    ] {
        assert_eq!(f.count(table), 0, "{table}");
    }
}

#[test]
fn receipts_calls_tombstones_and_last_snapshot_follow_history_lifetime() {
    let f = Fixture::new();
    f.add("first", 100);
    f.add("last", 200);
    f.store.write(|tx| {
        tx.execute("INSERT INTO obligations(run_id,position,handle,state,audit_at,detail,value_hash,settled_at) VALUES('first',0,'handle','settled',50,'{}',zeroblob(32),90)", [])?;
        tx.execute("INSERT INTO run_calls(run_id,position,kind,class,module,op,args_digest,outcome,issued_at,detail) VALUES('first',0,0,'keyed_mutation','test','write',zeroblob(32),'fulfilled',50,'{\"intent\":{\"idempotency_key\":\"write-key\"}}')", [])?;
        tx.execute("INSERT INTO tombstones VALUES('idempotency_key','success-key','first',90)", [])?;
        tx.execute("INSERT INTO trigger_inbox VALUES('flow','first',1,'first',0)", [])?;
        Ok(())
    }).unwrap();
    assert!(prune(&f.store, 199, 100).unwrap().pruned.is_empty());
    assert_eq!(f.count("obligations"), 1);
    assert_eq!(prune(&f.store, 200, 100).unwrap().pruned, ["first"]);
    for table in ["obligations", "run_calls", "trigger_inbox"] {
        assert_eq!(f.count(table), 0, "{table}");
    }
    assert_eq!(f.count("run_identities"), 1);
    assert_eq!(f.count("run_snapshots"), 1);
    let keys = f
        .store
        .read(|c| {
            Ok(
                c.prepare("SELECT kind,key FROM tombstones ORDER BY kind,key")?
                    .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?
                    .collect::<rusqlite::Result<Vec<_>>>()?,
            )
        })
        .unwrap();
    assert_eq!(
        keys,
        vec![
            ("idempotency_key".into(), "success-key".into()),
            ("trigger".into(), trigger_key("flow", "first"))
        ],
        "existing records stay, but the trigger's record is enough for this run"
    );
    assert_eq!(prune(&f.store, 300, 100).unwrap().pruned, ["last"]);
    assert_eq!(f.count("run_snapshots"), 0);
    assert_eq!(f.count("tombstones"), 3);
}

#[test]
fn a_frozen_or_archived_agents_runs_stay_and_a_moved_ones_go() {
    let f = Fixture::new();
    f.add("run", 100);
    let hold = |kind: &str| {
        f.store
            .write(|tx| {
                tx.execute(
                    "INSERT OR IGNORE INTO flows(flow_id,owner,created_at) VALUES('flow','agent',1)",
                    [],
                )?;
                tx.execute(
                    "INSERT OR REPLACE INTO agent_move_holds(agent_id,kind,cut_id,holder,at)
                     VALUES('agent',?1,'cut',CASE WHEN ?1<>'frozen' THEN 'elsewhere' END,1)",
                    [kind],
                )?;
                Ok(())
            })
            .unwrap();
    };
    let ids = f.store.read(|c| candidates(c, &START, 100, false)).unwrap();
    assert_eq!(ids, [(100, "run".to_owned())]);
    for kind in ["frozen", "archived"] {
        hold(kind);
        assert_eq!(
            f.store.write(|tx| prune_chunk(tx, &ids, 100, 200)).unwrap(),
            PruneReport::default(),
            "{kind} after the candidate scan"
        );
        assert_eq!(
            prune(&f.store, 200, 100).unwrap(),
            PruneReport::default(),
            "{kind}"
        );
    }
    hold("moved");
    assert_eq!(prune(&f.store, 200, 100).unwrap().pruned, ["run"]);
}

/// Counts the steps SQLite takes on the store's connection.
fn count_steps(f: &Fixture) -> Arc<std::sync::atomic::AtomicU64> {
    let steps = Arc::<std::sync::atomic::AtomicU64>::default();
    let counter = steps.clone();
    f.store
        .with_writer_for_test(|conn| {
            conn.progress_handler(
                1,
                Some(move || {
                    counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    false
                }),
            )
        })
        .unwrap();
    steps
}

/// `kept` old runs with an open obligation, which must stay, then enough later
/// runs without one for four batches.
fn long_cleanup(kept: usize) -> Fixture {
    let f = Fixture::new();
    f.store
        .write(|tx| {
            for n in 0..kept {
                let id = format!("kept-{n:04}");
                add_run(tx, &id, 100)?;
                tx.execute("INSERT INTO obligations(run_id,position,state,audit_at,detail) VALUES(?1,0,'open',50,'{}')", [&id])?;
            }
            for n in 0..3 * BATCH + 5 {
                // The later a run ended, the earlier its ID sorts.
                let ended = 200 + (n / 10) as i64;
                add_run(tx, &format!("free-{:04}", 9999 - n), ended)?;
            }
            add_run(tx, "young", 1001)
        })
        .unwrap();
    f
}

#[test]
fn a_long_cleanup_passes_the_kept_runs_once() {
    // Four batches, each with the steps it took. Now is 1100, so runs that ended
    // by 1000 are due.
    let batches = |f: &Fixture| -> Vec<u64> {
        let steps = count_steps(f);
        let mut from = None;
        let mut taken = Vec::new();
        for more in [true, true, true, false] {
            let before = steps.load(std::sync::atomic::Ordering::Relaxed);
            assert_eq!(prune_next(&f.store, 1100, 100, &mut from).unwrap(), more);
            assert_eq!(from.is_some(), more);
            taken.push(steps.load(std::sync::atomic::Ordering::Relaxed) - before);
        }
        taken
    };
    let free = batches(&long_cleanup(0));
    let f = long_cleanup(1000);
    let kept = batches(&f);
    let extra: Vec<u64> = kept
        .iter()
        .zip(&free)
        .map(|(a, b)| a.abs_diff(*b))
        .collect();
    assert!(extra[0] >= 1000, "the first batch passes them: {extra:?}");
    assert!(
        extra[1..].iter().all(|steps| steps * 10 < extra[0]),
        "a later batch passed them again: {extra:?}"
    );
    assert_eq!(f.count("run_history WHERE run_id LIKE 'kept-%'"), 1000);
    assert_eq!(f.count("run_history"), 1001);
}

#[test]
fn a_cleanup_in_batches_deletes_what_one_look_at_all_runs_finds() {
    let f = long_cleanup(BATCH + 20);
    let every_due_run = || -> Vec<String> {
        f.store
            .read(|c| {
                Ok(c.prepare(&format!("SELECT r.run_id FROM run_history r WHERE r.ended_at<=1000 AND {} AND NOT ({OBLIGATIONS}) ORDER BY +r.run_id", not_kept_for_a_cut()))?
                    .query_map([], |r| r.get(0))?
                    .collect::<rusqlite::Result<_>>()?)
            })
            .unwrap()
    };
    let all_runs = || -> Vec<String> {
        f.store
            .read(|c| {
                Ok(c.prepare("SELECT run_id FROM run_history ORDER BY run_id")?
                    .query_map([], |r| r.get(0))?
                    .collect::<rusqlite::Result<_>>()?)
            })
            .unwrap()
    };
    let due = every_due_run();
    let mut expected = all_runs();
    expected.retain(|id| !due.contains(id));

    let mut from = None;
    assert!(prune_next(&f.store, 1100, 100, &mut from).unwrap());
    // The cleanup has passed `kept-0000` when its obligation is settled.
    f.store
        .write(|tx| {
            tx.execute(
                "UPDATE obligations SET state='settled',value_hash=zeroblob(32),settled_at=90
                 WHERE run_id='kept-0000'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    while prune_next(&f.store, 1100, 100, &mut from).unwrap() {}
    assert_eq!(all_runs(), expected);

    // The next cleanup looks at the kept runs again.
    assert_eq!(every_due_run(), ["kept-0000"]);
    assert!(!prune_next(&f.store, 1100, 100, &mut from).unwrap());
    expected.retain(|id| id != "kept-0000");
    assert_eq!(all_runs(), expected);
}

#[test]
fn a_failed_batch_is_tried_again_from_where_it_began() {
    let f = long_cleanup(3);
    let mut from = None;
    prune_next(&f.store, 1100, 100, &mut from).unwrap();
    let before = from.clone();
    assert!(before.is_some());
    f.store.write(|tx| {
        // The first run of the next batch.
        tx.execute_batch("CREATE TRIGGER stop_prune BEFORE DELETE ON run_history WHEN old.run_id='free-9878' BEGIN SELECT RAISE(ABORT,'injected retention failure'); END;")?;
        Ok(())
    }).unwrap();
    prune_next(&f.store, 1100, 100, &mut from).unwrap_err();
    assert_eq!(from, before);
    f.store
        .write(|tx| {
            tx.execute_batch("DROP TRIGGER stop_prune")?;
            Ok(())
        })
        .unwrap();
    while prune_next(&f.store, 1100, 100, &mut from).unwrap() {}
    assert_eq!(f.count("run_history"), 3 + 1);
}

#[test]
fn due_runs_are_read_oldest_first_without_a_sort() {
    let f = Fixture::new();
    for unsettled in [false, true] {
        let plan: Vec<String> = f
            .store
            .read(|c| {
                Ok(
                    c.prepare(&format!("EXPLAIN QUERY PLAN {}", candidates_sql(unsettled)))?
                        .query_map(params![0, "", 0], |r| r.get(3))?
                        .collect::<rusqlite::Result<_>>()?,
                )
            })
            .unwrap();
        assert!(
            plan[0].starts_with("SEARCH r USING INDEX run_history_retention"),
            "{plan:?}"
        );
        assert!(
            plan.iter().all(|step| !step.contains("ORDER BY")),
            "a sort reads every due run: {plan:?}"
        );
    }
}

/// Run-log reclaim finds a pruned run by the run id of any of its records.
#[test]
fn a_retried_run_keeps_one_record_that_names_it_however_much_it_wrote() {
    let f = Fixture::new();
    f.add("first", 100);
    f.add("retry", 100);
    f.add("quiet-retry", 100);
    f.store
        .write(|tx| {
            tx.execute(
                "UPDATE run_history SET trigger_id='first' WHERE run_id<>'first'",
                [],
            )?;
            for (id, position) in [("first", 0), ("retry", 0), ("retry", 1)] {
                tx.execute("INSERT INTO run_calls(run_id,position,kind,class,module,op,args_digest,outcome,issued_at,detail) VALUES(?1,?2,0,'mutation','test','write',zeroblob(32),'fulfilled',50,json_object('intent',json_object('idempotency_key',?1||'-key-'||?2)))", params![id, position])?;
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(
        prune(&f.store, 200, 100).unwrap().pruned,
        ["first", "quiet-retry", "retry"]
    );
    let records: Vec<(String, String)> = f
        .store
        .read(|c| {
            Ok(
                c.prepare("SELECT kind,run_id FROM tombstones ORDER BY kind,run_id")?
                    .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
                    .collect::<rusqlite::Result<_>>()?,
            )
        })
        .unwrap();
    assert_eq!(
        records,
        [
            ("idempotency_key".into(), "quiet-retry".into()),
            ("idempotency_key".into(), "retry".into()),
            ("trigger".into(), "first".into())
        ]
    );
}

#[test]
fn a_snapshot_goes_with_its_last_run_and_only_its_flow_is_read() {
    let f = Fixture::new();
    let plan: Vec<String> = f
        .store
        .read(|c| {
            Ok(
                c.prepare(&format!("EXPLAIN QUERY PLAN {DELETE_UNUSED_SNAPSHOT}"))?
                    .query_map(params![1, "flow"], |r| r.get(3))?
                    .collect::<rusqlite::Result<_>>()?,
            )
        })
        .unwrap();
    assert!(
        plan.iter()
            .all(|step| !step.starts_with("SCAN") && !step.contains("TEMP B-TREE")),
        "{plan:?}"
    );
    for index in ["live_runs_flow_order", "run_history_flow_order"] {
        assert!(
            plan.iter()
                .any(|step| step.starts_with("SEARCH") && step.contains(index)),
            "{index}: {plan:?}"
        );
    }

    for (id, ended) in [("old-1", 100), ("old-2", 200), ("new", 300)] {
        f.add(id, ended);
    }
    f.store.write(|tx| {
        tx.execute("INSERT INTO run_snapshots(snapshot_id,flow_id,flow_version,code_hash,script,manifest) VALUES(2,'flow',2,zeroblob(32),'return 2','{}')", [])?;
        tx.execute("UPDATE run_history SET flow_version=2,snapshot_id=2 WHERE run_id='new'", [])?;
        Ok(())
    }).unwrap();
    for (now, pruned, left) in [(200, "old-1", 2), (300, "old-2", 1), (400, "new", 0)] {
        assert_eq!(prune(&f.store, now, 100).unwrap().pruned, [pruned]);
        assert_eq!(f.count("run_snapshots"), left, "after {pruned}");
    }
}

#[test]
fn live_identity_keeps_the_last_shared_code_snapshot() {
    let f = Fixture::new();
    f.add("closed", 100);
    f.store.write(|tx| {
        tx.execute("INSERT INTO live_runs(run_id,flow_id,flow_version,trigger_id,trigger_kind,trigger,attempt,admitted_at,admit_seq,admit_epoch,admit_segment,admit_offset,deadline_ms,self_input,params_input,grant_guards,end_instance,snapshot_id) VALUES('live','flow',1,'live','manual','{}',1,0,2,1,0,0,100,'{}','{}','[]',0,1)", [])?;
        Ok(())
    }).unwrap();
    assert_eq!(prune(&f.store, 200, 100).unwrap().pruned, ["closed"]);
    assert_eq!(f.count("live_runs"), 1);
    assert_eq!(f.count("run_identities"), 1);
    assert_eq!(f.count("run_snapshots"), 1);
}

#[test]
fn all_obligation_kinds_protect_runs_without_starving_other_candidates() {
    let f = Fixture::new();
    for n in 0..130 {
        let id = format!("open-{n:03}");
        f.add(&id, 100);
        f.store.write(|tx| {
            tx.execute("INSERT INTO obligations(run_id,position,state,audit_at,detail) VALUES(?1,0,'open',50,'{}')", [&id])?;
            Ok(())
        }).unwrap();
    }
    for id in ["dollars", "card", "refusal", "free"] {
        f.add(id, 100);
    }
    f.store.write(|tx| {
        tx.execute("INSERT INTO classify_costs(kind,run_id,position,flow_id,created_at,reserved,args) VALUES('flow','dollars',0,'flow',50,1,'{}')", [])?;
        tx.execute("INSERT INTO decision_cards(dedup_key,kind,flow_id,version,run_id,position,call_key,instance,card,state,created_at) VALUES('card','reconcile','flow',1,'card',0,'key',1,'{}','open',50)", [])?;
        tx.execute("INSERT INTO outbox(at,kind,flow_id,body) VALUES(50,'refusal_committed','flow','{\"run_id\":\"refusal\"}')", [])?;
        Ok(())
    }).unwrap();
    assert_eq!(prune(&f.store, 200, 100).unwrap().pruned, ["free"]);
    assert_eq!(f.count("run_history"), 133);
}

#[test]
fn history_predicates_keep_identity_dependencies_and_latest_reenable() {
    let f = Fixture::new();
    f.add("kept", 200);
    f.store.write(|tx| {
        for id in ["kept", "gone"] {
            tx.execute("INSERT INTO quarantine(run_id,position,settlement,value,payload_hash,reason,at) VALUES(?1,0,'fulfilled','1',zeroblob(32),'unknown_call',1)", [id])?;
            tx.execute("INSERT INTO audit(at,actor,action,run_id,detail) VALUES(1,'test','test',?1,'{}')", [id])?;
        }
        for n in 1..=2 {
            tx.execute("INSERT INTO decision_cards(dedup_key,kind,flow_id,version,instance,card,state,created_at,answered_at) VALUES(?1,'reenable','flow',1,?2,'{}','declined',1,2)", params![format!("reenable-{n}"),n])?;
        }
        Ok(())
    }).unwrap();
    assert!(!prune_history(&f.store, 100, 100, |_| vec![]).unwrap());
    for table in ["quarantine", "audit", "decision_cards"] {
        assert_eq!(f.count(table), 1, "{table}");
    }
    prune(&f.store, 300, 100).unwrap();
    prune_history(&f.store, 300, 300, |_| vec![]).unwrap();
    for table in ["quarantine", "audit"] {
        assert_eq!(f.count(table), 0, "{table}");
    }
    assert_eq!(f.count("decision_cards"), 1);
}

#[test]
fn history_preserves_current_schedule_quarantine() {
    let f = Fixture::new();
    f.store
        .write(|tx| {
            tx.execute_batch(
                "INSERT INTO schedules(flow_id,version,spec,state,anchor_ms,updated_at)
             VALUES ('quarantined',1,'{}','disabled',0,10),
                    ('resumed',1,'{}','active',0,10);
             INSERT INTO audit(at,actor,action,detail) VALUES
             (1,'runtime','schedule.corrupt','{\"flow_id\":\"quarantined\"}'),
             (10,'runtime','schedule.corrupt','{\"flow_id\":\"quarantined\"}'),
             (10,'runtime','schedule.corrupt','{\"flow_id\":\"resumed\"}'),
             (10,'runtime','schedule.corrupt','invalid');",
            )?;
            Ok(())
        })
        .unwrap();
    prune_history(&f.store, 100, 100, |_| vec![]).unwrap();
    assert_eq!(f.count("audit"), 1);
    let kept: (i64, String) = f
        .store
        .read(|c| {
            Ok(c.query_row(
                "SELECT at,json_extract(detail,'$.flow_id') FROM audit",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?)
        })
        .unwrap();
    assert_eq!(kept, (10, "quarantined".into()));
}

#[test]
fn outbox_retention_keeps_each_unfinished_delivery_path() {
    let f = Fixture::new();
    f.store
        .write(|tx| {
            tx.execute_batch(
                "INSERT INTO outbox(at,kind,flow_id,body,delivered_at,bus_published_at) VALUES
             (1,'flow.owner_notice','bus-done-call-pending','{}',NULL,2),
            (1,'flow.owner_notice','bus-pending','{}',2,NULL),
            (1,'flow.owner_notice','done','{}',2,2),
             (1,'flow.owner_cards','cards-pending','{}',NULL,NULL),
             (1,'flow.owner_cards','cards-done','{}',2,2),
             (1,'codemode.late_result_ready','wake-pending','{}',NULL,NULL),
             (1,'codemode.late_result_ready','wake-done','{}',NULL,2),
             (1,'attribution.fact','fact-pending','{}',NULL,NULL),
              (1,'attribution.fact','fact-done','{}',NULL,2),
              (1,'secret.revoke_flow_grants','revoke-pending','{}',NULL,NULL),
              (1,'secret.revoke_flow_grants','revoke-done','{}',2,NULL);",
            )?;
            tx.execute("INSERT INTO flows(flow_id,owner,approved_version,created_at,first_approved_at) VALUES('forever','agent_owner',1,1,1)",[])?;
            crate::attribution::flow_approved(tx,"forever",false,1)?;
            tx.execute("UPDATE outbox SET bus_published_at=2 WHERE kind='attribution.fact' AND flow_id='forever'",[])?;
            Ok(())
        })
        .unwrap();
    prune_history(&f.store, 100, 100, |_| vec![]).unwrap();
    let kept = f
        .store
        .read(|c| {
            Ok(c.prepare("SELECT flow_id FROM outbox ORDER BY flow_id")?
                .query_map([], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .unwrap();
    assert_eq!(
        kept,
        [
            "bus-pending",
            "cards-pending",
            "fact-pending",
            "revoke-pending",
            "wake-pending"
        ]
    );
    assert_eq!(f.count("attribution_facts"), 1);
}

#[test]
fn rate_windows_use_live_snapshot_and_transactional_closed_obligations() {
    let f = Fixture::new();
    f.add("closed", 100);
    f.store.write(|tx| {
        tx.execute("INSERT INTO obligations(run_id,position,state,audit_at,detail) VALUES('closed',0,'unknown',250,'{}')", [])?;
        for start in [0,100,200,300] {
            tx.execute("INSERT INTO rate_windows(flow_id,window_ms,window_start,runs) VALUES('flow',100,?1,1)", [start])?;
        }
        Ok(())
    }).unwrap();
    let calls = std::cell::Cell::new(0);
    prune_history(&f.store, 500, 350, |flow| {
        assert_eq!(flow, "flow");
        // Snapshot and revalidation both happen without the SQLite connection.
        f.store
            .read(|c| {
                assert!(c.is_autocommit());
                Ok(())
            })
            .unwrap();
        calls.set(calls.get() + 1);
        vec![150]
    })
    .unwrap();
    assert_eq!(calls.get(), 2);
    let starts = f
        .store
        .read(|c| {
            Ok(
                c.prepare("SELECT window_start FROM rate_windows ORDER BY window_start")?
                    .query_map([], |r| r.get::<_, i64>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()?,
            )
        })
        .unwrap();
    assert_eq!(starts, [100, 200, 300]);
    let snapshots = std::cell::Cell::new(0);
    assert!(
        prune_history(&f.store, 500, 350, |_| {
            snapshots.set(snapshots.get() + 1);
            if snapshots.get() == 1 {
                vec![150]
            } else {
                vec![]
            }
        })
        .unwrap(),
        "accounting changes request a prompt maintenance pass"
    );
    prune_history(&f.store, 500, 350, |_| vec![]).unwrap();
    assert_eq!(f.count("rate_windows"), 2);
}

#[test]
fn live_rate_windows_do_not_starve_later_expired_windows() {
    let f = Fixture::new();
    f.store.write(|tx| {
        for start in 0..=128 {
            tx.execute("INSERT INTO rate_windows(flow_id,window_ms,window_start,runs) VALUES('flow',1,?1,1)", [start])?;
        }
        Ok(())
    }).unwrap();
    assert!(!prune_history(&f.store, 200, 200, |_| (0..128).collect()).unwrap());
    assert_eq!(f.count("rate_windows"), 128);
    f.store
        .read(|c| {
            assert_eq!(
                c.query_row("SELECT max(window_start) FROM rate_windows", [], |r| r
                    .get::<_, i64>(0))?,
                127
            );
            Ok(())
        })
        .unwrap();
}

fn receipts(f: &Fixture, run: &str) -> String {
    f.store
        .read(|c| {
            Ok(c.query_row(
                "SELECT receipts FROM run_history WHERE run_id=?1",
                [run],
                |r| r.get(0),
            )?)
        })
        .unwrap()
}

const RECEIPT: &str = r#"{"0":{"handle":"h","audit_at":1,"value_hash":null,"settled_at":2}}"#;

fn add_with_receipt(tx: &Transaction<'_>, id: &str, ended: i64) -> Result<()> {
    add_run(tx, id, ended)?;
    tx.execute(
        "UPDATE run_history SET receipts=?2 WHERE run_id=?1",
        [id, RECEIPT],
    )?;
    Ok(())
}

#[test]
fn receipts_are_trimmed_in_batches_and_an_idle_pass_writes_nothing() {
    let f = Fixture::new();
    let runs = BATCH + 5;
    f.store
        .write(|tx| {
            for n in 0..runs {
                // Several runs end in the same millisecond, so the saved
                // position has to tell them apart by run id.
                add_with_receipt(tx, &format!("run-{n:03}"), 100 + n as i64 / 50)?;
            }
            add_with_receipt(tx, "young", 200)
        })
        .unwrap();
    let left = "run_history WHERE receipts<>'{}'";
    let writes = f.store.write_transactions_for_test();
    assert!(trim_receipts(&f.store, 199).unwrap(), "a full batch");
    assert_eq!(f.count(left), 5 + 1);
    assert_eq!(
        f.store.write_transactions_for_test() - writes,
        BATCH.div_ceil(RECEIPT_CHUNK) as u64
    );
    assert!(!trim_receipts(&f.store, 199).unwrap());
    assert_eq!(f.count(left), 1);
    assert_eq!(receipts(&f, "young"), RECEIPT);

    let writes = f.store.write_transactions_for_test();
    assert!(!trim_receipts(&f.store, 199).unwrap());
    assert_eq!(f.store.write_transactions_for_test(), writes);
    // The summaries themselves stay for their own 90 days.
    assert_eq!(f.count("run_history"), runs as i64 + 1);
}

#[test]
fn old_flow_replies_are_cleared_in_batches_and_keep_their_keys() {
    let f = Fixture::new();
    let calls = BATCH + 5;
    let add =
        |tx: &Transaction<'_>, key: &str, result: Option<&str>, saved_at: i64| -> Result<()> {
            tx.execute(
                "INSERT INTO flow_tool_calls(carrier,call_key,agent,result,saved_at)
             VALUES ('broca',?1,'agent',?2,?3)",
                params![key, result, saved_at],
            )?;
            Ok(())
        };
    f.store
        .write(|tx| {
            // Replies saved before their time was recorded have time zero.
            for n in 0..calls {
                add(tx, &format!("old-{n:03}"), Some("{}"), 0)?;
            }
            add(tx, "yesterday", Some("{}"), 150)?;
            add(tx, "young", Some("{}"), 200)?;
            add(tx, "unanswered", None, 0)
        })
        .unwrap();
    let left = "flow_tool_calls WHERE result IS NOT NULL";
    let writes = f.store.write_transactions_for_test();
    assert!(clear_flow_replies(&f.store, 200).unwrap(), "a full batch");
    assert_eq!(f.count(left), 5 + 2);
    assert_eq!(
        f.store.write_transactions_for_test() - writes,
        BATCH.div_ceil(FLOW_REPLY_CHUNK) as u64
    );
    assert!(!clear_flow_replies(&f.store, 200).unwrap());
    assert_eq!(f.count(left), 1);
    assert_eq!(f.count("flow_tool_calls"), calls as i64 + 3);
    let time = |key: &str| {
        f.store
            .read(|c| {
                Ok(c.query_row(
                    "SELECT saved_at FROM flow_tool_calls WHERE call_key=?1",
                    [key],
                    |r| r.get::<_, i64>(0),
                )?)
            })
            .unwrap()
    };
    // A finished call stays apart from one whose reply was never saved.
    assert_eq!(
        (time("old-000"), time("yesterday"), time("unanswered")),
        (1, 150, 0)
    );

    let writes = f.store.write_transactions_for_test();
    assert!(!clear_flow_replies(&f.store, 200).unwrap());
    assert_eq!(f.store.write_transactions_for_test(), writes);
}

#[test]
fn a_run_with_anything_unsettled_keeps_its_receipts() {
    let f = Fixture::new();
    f.store
        .write(|tx| {
            for id in ["call", "dollars", "card", "broca", "refusal", "free"] {
                add_with_receipt(tx, id, 100)?;
            }
            tx.execute("INSERT INTO obligations(run_id,position,state,audit_at,detail) VALUES('call',1,'open',50,'{}')", [])?;
            tx.execute("INSERT INTO classify_costs(kind,run_id,position,flow_id,created_at,reserved,args) VALUES('flow','dollars',0,'flow',50,1,'{}')", [])?;
            tx.execute("INSERT INTO decision_cards(dedup_key,kind,flow_id,version,run_id,position,call_key,instance,card,state,created_at) VALUES('card','reconcile','flow',1,'card',0,'key',1,'{}','open',50)", [])?;
            tx.execute("INSERT INTO broca_calls VALUES('send','broca',0,'{\"acknowledged\":false}')", [])?;
            tx.execute("INSERT INTO outbox(at,kind,flow_id,body) VALUES(50,'refusal_committed','flow','{\"run_id\":\"refusal\"}')", [])?;
            Ok(())
        })
        .unwrap();
    trim_receipts(&f.store, 100).unwrap();
    for id in ["call", "dollars", "card", "broca", "refusal"] {
        assert_eq!(receipts(&f, id), RECEIPT, "{id}");
    }
    assert_eq!(receipts(&f, "free"), "{}");
}

#[test]
fn receipt_candidates_start_at_the_saved_position() {
    let f = Fixture::new();
    let plan: Vec<String> = f
        .store
        .read(|c| {
            Ok(
                c.prepare(&format!("EXPLAIN QUERY PLAN {RECEIPT_CANDIDATES}"))?
                    .query_map(params![0, "", 0], |r| r.get(3))?
                    .collect::<rusqlite::Result<_>>()?,
            )
        })
        .unwrap();
    assert_eq!(plan.len(), 1, "a sort would read every due run: {plan:?}");
    assert!(
        plan[0].starts_with("SEARCH r USING COVERING INDEX run_history_retention"),
        "{plan:?}"
    );
}
