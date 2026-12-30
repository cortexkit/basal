use super::*;
use crate::{
    Boundary, Hooks, Step,
    run_log::{self, RunLog},
    run_records::Record,
    run_store_sql as sql,
};

#[derive(Debug, Clone, Copy)]
enum RestoreCase {
    Absent,
    Foreign,
    Older,
    Newer,
}

struct Cut(Boundary);
impl Hooks for Cut {
    fn at(&self, _: &str, boundary: &Boundary) -> Step {
        crate::run_store::lock_order::assert_lock_free();
        if boundary == &self.0 {
            Step::Crash
        } else {
            Step::Continue
        }
    }
}

fn log_config(root: &std::path::Path, store: &Store, hooks: Arc<dyn Hooks>) -> run_log::Config {
    run_log::Config {
        directory: root.join("run-log"),
        identity: run_log::Identity {
            store_id: store.store_id().as_bytes().try_into().unwrap(),
            log_epoch: 1,
        },
        lease_epoch: store.lease_epoch(),
        target_size: run_log::Config::TARGET_SIZE,
        hooks,
    }
}

fn restore_case(case: RestoreCase, cut: Option<Boundary>) {
    let f = Fixture::new(false);
    let mut ids = Vec::new();
    for flow in ["repeating", "one-time"] {
        f.install(flow, 1, json!({"ops":[{"module":"test","op":"write"}]}));
        let id = f.admit(flow, flow);
        f.host.accept.store(true, Ordering::SeqCst);
        let mut worker = ScriptedWorker::new(vec![
            op(0, "write", json!({})),
            WorkerMessage::Blocked { awaiting: vec![0] },
            suspended(vec![0]),
        ]);
        let activated = f.rt.activate(&id, &mut worker).unwrap();
        assert!(
            matches!(activated, ActivationEnd::Suspended { .. }),
            "{activated:?}"
        );
        ids.push(id);
    }
    assert_eq!(f.host.sent.lock().unwrap().len(), 2);
    // The production Broca table still references SQLite's journal table until
    // execution switches to run-log identities. Model its durable saved handles
    // against the new identities without creating journal rows merely to satisfy
    // that temporary foreign key.
    f.rt.store().write(|tx| {
        tx.execute("DROP TABLE broca_calls", [])?;
        tx.execute_batch("CREATE TABLE broca_calls(send_id TEXT PRIMARY KEY,run_id TEXT,position INTEGER,snapshot TEXT)")?;
        for id in &ids {
            tx.execute("INSERT INTO broca_calls VALUES(?1,?1,0,?2)", rusqlite::params![id, json!({"params":"{}","handle":format!("handle:{id}"),"acknowledged":false}).to_string()])?;
        }
        // Only a template instance can start at one time. The notice reads that
        // from the run's saved manifest, so say it there.
        tx.execute(
            "UPDATE run_snapshots SET manifest=json_set(manifest,'$.trigger.schedule',json('{\"at\":\"2030-01-01T00:00:00Z\"}'))
             WHERE snapshot_id=(SELECT snapshot_id FROM live_runs WHERE run_id=?1)",
            [&ids[1]],
        )?;
        Ok(())
    }).unwrap();
    let Fixture {
        rt,
        root,
        host,
        catalog,
        clock,
    } = f;
    rt.quiesce();
    drop(rt);
    let store = Arc::new(Store::open(root.join("store.db"), Durability::default()).unwrap());
    let before_epoch = store.read(sql::meta).unwrap().log_epoch;
    let original_rows = store
        .read(|c| Ok(c.query_row("SELECT count(*) FROM live_runs", [], |r| r.get::<_, i64>(0))?))
        .unwrap();
    assert_eq!(original_rows, 2);
    let epoch_dir = root.join("run-log").join(format!("e{before_epoch}"));
    match case {
        RestoreCase::Absent => std::fs::remove_dir_all(root.join("run-log")).unwrap(),
        RestoreCase::Foreign => {
            // A complete foreign epoch directory is restore evidence, rather
            // than damage within the current epoch's durable prefix.
            std::fs::rename(&epoch_dir, root.join("run-log/e99")).unwrap();
        }
        RestoreCase::Older => {
            let hwm = store.read(sql::meta).unwrap().log_hwm.lsn;
            // The second admission commits a watermark inside a valid record
            // stream. Rewind to the first admission's known record boundary.
            let first = store
                .read(|c| Ok(sql::live(c, &ids[0])?.unwrap().admit_lsn.lsn))
                .unwrap();
            assert!(hwm > first);
            std::fs::OpenOptions::new()
                .write(true)
                .open(epoch_dir.join(format!("{:016x}.seg", first.sequence)))
                .unwrap()
                .set_len(first.offset)
                .unwrap();
        }
        RestoreCase::Newer => {
            let spare = store
                .read(|c| sql::segments(c, before_epoch))
                .unwrap()
                .into_iter()
                .find(|s| s.state == run_log::SegmentState::Reserved)
                .unwrap();
            std::fs::copy(
                epoch_dir.join(format!("{:016x}.seg", spare.seq)),
                epoch_dir.join("0000000000000099.seg"),
            )
            .unwrap();
        }
    }
    if let Some(boundary) = cut {
        assert!(matches!(
            RunLog::<Record>::open_restoring(
                log_config(&root, &store, Arc::new(Cut(boundary))),
                store.clone()
            ),
            Err(run_log::Error::Cut)
        ));
    }
    let (log, recovered) = RunLog::<Record>::open_restoring(
        log_config(&root, &store, Arc::new(NoHooks)),
        store.clone(),
    )
    .unwrap();
    assert!(recovered.records.is_empty());
    assert_eq!(store.read(sql::meta).unwrap().log_epoch, before_epoch + 1);
    drop(log);
    let meta = store.read(sql::meta).unwrap();
    let (log, recovered) = RunLog::<Record>::open_restoring(
        log_config(&root, &store, Arc::new(NoHooks)),
        store.clone(),
    )
    .unwrap();
    assert_eq!(
        store.read(sql::meta).unwrap(),
        meta,
        "repeat boot must not reinitialize or advance epoch"
    );
    let log = Arc::new(log);
    let hosts = Arc::new(
        crate::run_host::RecoveredHosts::recover(
            store.clone(),
            log.clone(),
            Arc::new(log.watermark()),
            &recovered.records,
            run_driver::Budgets {
                dispatch_window_ms: 60_000,
                dispatches: 1000,
                cost_micros: u64::MAX,
                cost_window: None,
            },
            Arc::new(NoHooks),
            clock.clone(),
        )
        .unwrap(),
    );
    assert!(hosts.registry().snapshot().is_empty());
    let rt = Runtime::new_staged(
        hosts.clone(),
        host.clone(),
        catalog,
        Arc::new(NoHooks),
        None,
        config(&clock),
    )
    .unwrap();
    rt.recover().unwrap();
    assert!(rt.startable().unwrap().is_empty());
    assert_eq!(
        host.sent.lock().unwrap().len(),
        2,
        "restore must never automatically resend an unkeyed write"
    );
    assert!(
        rt.reconcile_history_lost(&ids[0], true, "operator")
            .is_err(),
        "the start has already ended the run"
    );
    let notices: Vec<_> = rt
        .outbox()
        .unwrap()
        .into_iter()
        .filter(|row| row.kind == "flow.owner_notice")
        .map(|row| serde_json::from_str::<Value>(&row.body).unwrap())
        .collect();
    assert_eq!(notices.len(), 1, "only what came once is lost: {notices:?}");
    assert_eq!(notices[0]["flow_id"], "one-time");
    assert_eq!(notices[0]["error_kind"], "history_lost");
    // The lost run no longer holds up its flow.
    let Admission::Admitted { run_id: next } = rt
        .admit_trigger("repeating", "next", JsonText::null())
        .unwrap()
    else {
        panic!("the next run of the flow must start")
    };
    assert!(!ids.contains(&next));
    let registered = i64::try_from(hosts.registry().snapshot().len()).unwrap();
    store
        .read(|c| {
            for id in &ids {
                assert!(sql::live(c, id)?.is_none());
                let history = sql::history(c, id)?.unwrap();
                assert!(history.history_lost);
                assert_eq!(history.state, RunState::Cancelled);
                assert_eq!(history.error_kind.as_deref(), Some("history_lost"));
                let obligation = sql::obligation(c, id, 0)?.unwrap();
                assert_eq!(
                    obligation.handle.as_deref(),
                    Some(format!("handle:{id}").as_str())
                );
            }
            assert_eq!(
                c.query_row(
                    "SELECT count(*) FROM live_runs WHERE history_lost=0",
                    [],
                    |r| r.get::<_, i64>(0)
                )?,
                registered
            );
            Ok(())
        })
        .unwrap();
    assert_eq!(
        host.sent.lock().unwrap().len(),
        2,
        "the next run does not resend the old call"
    );
}

#[test]
fn runs_that_lost_their_log_end_at_the_start_for_each_restore_cause() {
    for case in [
        RestoreCase::Absent,
        RestoreCase::Foreign,
        RestoreCase::Older,
        RestoreCase::Newer,
    ] {
        restore_case(case, None);
    }
}

pub(crate) fn crash_case(boundary: Boundary) {
    restore_case(RestoreCase::Absent, Some(boundary));
}
