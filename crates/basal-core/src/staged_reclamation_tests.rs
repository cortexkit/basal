use super::*;
use crate::{
    run_log::{Lsn, RunLog},
    run_records::Record,
    run_store_sql::{self as sql, GcFloor},
};

fn log(rt: &Runtime) -> &RunLog<Record> {
    rt.shared
        .staged_hosts
        .as_ref()
        .unwrap()
        .log
        .file_log()
        .expect("production runtime must own a file-backed log")
}

fn floor(rt: &Runtime) -> GcFloor {
    rt.store().read(|c| Ok(sql::meta(c)?.gc_floor)).unwrap()
}

fn segment(root: &std::path::Path, epoch: u64, sequence: u64) -> PathBuf {
    root.join("run-log")
        .join(format!("e{epoch}"))
        .join(format!("{sequence:016x}.seg"))
}

fn finish(f: &Fixture, trigger: &str) -> String {
    let id = f.admit("finished", trigger);
    succeed(f, &id);
    id
}

fn succeed(f: &Fixture, id: &str) {
    let mut worker = ScriptedWorker::new(vec![finished()]);
    assert!(matches!(
        f.rt.activate(id, &mut worker).unwrap(),
        ActivationEnd::Succeeded { .. }
    ));
}

fn seal(rt: &Runtime) -> u64 {
    let sequence = log(rt).synced_lsn().sequence;
    assert!(log(rt).rotate().unwrap().sequence > sequence);
    sequence
}

#[test]
fn runtime_maintenance_reclaims_below_live_starts_on_retention_cadence() {
    let f = Fixture::new(false);
    f.install("finished", 1, json!({}));
    f.install("live", 1, json!({}));
    let mut sealed = Vec::new();
    let mut closed = Vec::new();
    for i in 0..3 {
        closed.push(finish(&f, &format!("closed-{i}")));
        sealed.push(seal(&f.rt));
    }

    f.host.accept.store(true, Ordering::SeqCst);
    let live = f.admit("live", "waiting");
    let mut worker = ScriptedWorker::new(vec![
        op(0, "query", json!({})),
        WorkerMessage::Blocked { awaiting: vec![0] },
        suspended(vec![0]),
    ]);
    assert_eq!(
        f.rt.activate(&live, &mut worker).unwrap(),
        ActivationEnd::Suspended { awaited: vec![0] }
    );
    let start: Lsn =
        f.rt.shared
            .staged_hosts
            .as_ref()
            .unwrap()
            .registry()
            .reclaim_starts()[&live];
    assert_eq!(seal(&f.rt), start.sequence);
    finish(&f, "after-live");
    let later = seal(&f.rt);
    let active = log(&f.rt).synced_lsn().sequence;
    let before = floor(&f.rt);
    assert!(sealed.iter().all(|seq| *seq < start.sequence));
    for &seq in &sealed {
        assert!(segment(&f.root, before.log_epoch, seq).exists());
    }

    f.rt.enforce_deadlines().unwrap();
    let after = floor(&f.rt);
    assert!(after.first_retained > before.first_retained);
    assert_eq!(after.first_retained, start.sequence);
    assert_eq!(after.live_starts.get(&live), Some(&start));
    for &seq in &sealed {
        assert!(!segment(&f.root, after.log_epoch, seq).exists());
    }
    for seq in [start.sequence, later, active] {
        assert!(segment(&f.root, after.log_epoch, seq).exists());
    }
    for id in closed {
        assert_eq!(f.rt.run(&id).unwrap().state, RunState::Succeeded);
    }

    // Closing the last live run makes its sealed segment eligible, but it
    // must wait for the same maintenance timer rather than self-waking.
    f.rt.cancel(&live, "operator").unwrap();
    f.rt.enforce_deadlines().unwrap();
    assert_eq!(floor(&f.rt), after);
    assert!(segment(&f.root, after.log_epoch, start.sequence).exists());
    f.rt.store()
        .write(|tx| {
            tx.execute("UPDATE schedules SET state='disabled'", [])?;
            Ok(())
        })
        .unwrap();
    let due = f.rt.shared.retention_next.lock().unwrap().unwrap();
    assert!(due > f.clock.now_ms());
    assert_eq!(f.rt.next_wake_at(None).unwrap(), Some(due));
    f.clock.set(due);
    f.rt.enforce_deadlines().unwrap();
    assert_eq!(floor(&f.rt).first_retained, active);
    assert!(!segment(&f.root, after.log_epoch, start.sequence).exists());
    assert!(!segment(&f.root, after.log_epoch, later).exists());
    assert!(segment(&f.root, after.log_epoch, active).exists());
    assert_eq!(f.rt.next_wake_at(None).unwrap(), Some(due + 3_600_000));
}

/// A run that waits for hours is written out again only when that helps: once it
/// is old enough, after it changed, and when its start keeps a sealed segment.
/// Deletions that go on every second in the tables don't count.
#[test]
fn an_unchanged_run_is_written_out_again_only_to_free_a_segment() {
    let f = Fixture::new(false);
    f.install("live", 1, json!({"deadline":"12h"}));
    f.host.accept.store(true, Ordering::SeqCst);
    let live = f.admit("live", "waiting");
    let mut worker = ScriptedWorker::new(vec![
        op(0, "query", json!({})),
        WorkerMessage::Blocked { awaiting: vec![0] },
        suspended(vec![0]),
    ]);
    assert_eq!(
        f.rt.activate(&live, &mut worker).unwrap(),
        ActivationEnd::Suspended { awaited: vec![0] }
    );
    let end = || log(&f.rt).synced_lsn();
    let log_due = || f.rt.shared.log_next.lock().unwrap().unwrap();
    let start = || {
        f.rt.shared
            .staged_hosts
            .as_ref()
            .unwrap()
            .registry()
            .reclaim_starts()[&live]
    };
    let first = start();
    f.rt.enforce_deadlines().unwrap();
    let young = end();
    // A full batch of deletions makes the next pass over the tables due soon.
    for _ in 0..3 {
        f.clock.advance(15 * 60_000);
        *f.rt.shared.retention_next.lock().unwrap() = Some(f.clock.now_ms());
        f.rt.enforce_deadlines().unwrap();
        assert_eq!(end(), young, "deletions in the tables wrote a run");
    }
    assert!(f.rt.next_wake_at(None).unwrap().unwrap() <= log_due());
    f.clock.set(log_due());
    f.rt.enforce_deadlines().unwrap();
    let written = end();
    assert!(written > young);
    assert!(start() > first);
    for _ in 0..2 {
        f.clock.set(log_due());
        f.rt.enforce_deadlines().unwrap();
        assert_eq!(end(), written, "an unchanged run was written again");
    }
    let held = seal(&f.rt);
    assert_eq!(start().sequence, held);
    f.clock.set(log_due());
    f.rt.enforce_deadlines().unwrap();
    assert!(start().sequence > held);
    assert_eq!(floor(&f.rt).first_retained, start().sequence);
    let written = end();
    f.clock.set(log_due());
    f.rt.enforce_deadlines().unwrap();
    assert_eq!(end(), written);
}

#[test]
fn production_runtime_first_maintenance_reclaims_sealed_backlog() {
    let mut f = Fixture::new(false);
    Arc::make_mut(&mut f.rt.config).rate.max_runs = 94;
    f.install("finished", 1, json!({}));
    let mut sealed = Vec::new();
    for i in 0..94 {
        finish(&f, &format!("backlog-{i}"));
        sealed.push(seal(&f.rt));
    }
    let active = log(&f.rt).synced_lsn().sequence;
    let before = floor(&f.rt);
    let store = f.rt.shared.store.clone();
    let Fixture {
        rt,
        root,
        host,
        catalog,
        clock,
    } = f;
    drop(rt);

    // Reopen through the ordinary production constructor, with no test-only
    // replacement for the record log or the maintenance service.
    let rt = Runtime::new(
        store,
        host,
        catalog,
        Arc::new(NoHooks),
        None,
        config(&clock),
    )
    .unwrap();
    assert_eq!(floor(&rt), before);
    for &seq in &sealed {
        assert!(segment(&root, before.log_epoch, seq).exists());
    }
    assert_eq!(rt.next_wake_at(None).unwrap(), Some(clock.now_ms()));
    assert!(rt.enforce_deadlines().unwrap().is_empty());
    let after = floor(&rt);
    assert_eq!(after.first_retained, active);
    assert!(after.first_retained > before.first_retained);
    assert!(after.live_starts.is_empty());
    for &seq in &sealed {
        assert!(
            !segment(&root, after.log_epoch, seq).exists(),
            "startup maintenance left sealed segment {seq}"
        );
    }
    assert!(segment(&root, after.log_epoch, active).exists());
    assert_eq!(
        rt.next_wake_at(None).unwrap(),
        Some(clock.now_ms() + 3_600_000)
    );
}

#[test]
fn retention_checkpoints_a_live_run_before_reclaiming_the_finished_prefix() {
    let f = Fixture::new(false);
    f.install("finished", 1, json!({}));
    f.install("live", 1, json!({}));
    f.host.accept.store(true, Ordering::SeqCst);
    let live = f.admit("live", "waiting");
    let mut worker = ScriptedWorker::new(vec![
        op(0, "query", json!({})),
        WorkerMessage::Blocked { awaiting: vec![0] },
        suspended(vec![0]),
    ]);
    assert_eq!(
        f.rt.activate(&live, &mut worker).unwrap(),
        ActivationEnd::Suspended { awaited: vec![0] }
    );
    let mut sealed = vec![seal(&f.rt)];
    for i in 0..4 {
        finish(&f, &format!("after-live-{i}"));
        sealed.push(seal(&f.rt));
    }
    let active = log(&f.rt).synced_lsn().sequence;
    f.rt.enforce_deadlines().unwrap();
    let after = floor(&f.rt);
    assert_eq!(
        after.first_retained, active,
        "the live run pinned the prefix"
    );
    assert_eq!(after.live_starts[&live].sequence, active);
    for seq in sealed {
        assert!(!segment(&f.root, after.log_epoch, seq).exists());
    }

    let store = f.rt.shared.store.clone();
    let Fixture {
        rt,
        host,
        catalog,
        clock,
        ..
    } = f;
    drop(rt);
    let reopened = Runtime::new(
        store,
        host,
        catalog,
        Arc::new(NoHooks),
        None,
        config(&clock),
    )
    .unwrap();
    let state = reopened.staged_snapshot(&live).unwrap();
    assert_eq!(state.calls.len(), 1);
    assert!(state.calls[&0].accepted.is_some());
}

/// An agent that left this computer and comes back without its flows, or with
/// flows from an older archive, takes the histories of its runs here away while
/// the run log may still hold those runs. The tombstone written when a run ended
/// is then the only proof that it did, so the log can be reclaimed. A second run
/// of the same trigger needs one too, although it made no call.
#[test]
fn a_move_that_drops_finished_histories_does_not_stop_log_reclaim() {
    reclaim_after_a_move_drops_histories(false);
}

/// Earlier builds ended a retried run that made no write without leaving a
/// tombstone. The move deletes its history, so it has to write the tombstone.
#[test]
fn a_move_that_drops_a_history_without_end_proof_does_not_stop_log_reclaim() {
    reclaim_after_a_move_drops_histories(true);
}

fn reclaim_after_a_move_drops_histories(retried_without_proof: bool) {
    const AGENT: &str = "agent_mover";
    let f = Fixture::new(false);
    f.install("finished", 1, json!({}));
    let store = f.rt.store();
    store
        .write(|tx| {
            tx.execute("UPDATE flows SET owner=?1", [AGENT])?;
            Ok(())
        })
        .unwrap();
    let id = finish(&f, "before-the-move");
    let mut sealed = vec![seal(&f.rt)];
    let retry = f.rt.retrigger(&id).unwrap();
    succeed(&f, retry.run_id().unwrap());
    if retried_without_proof {
        let removed = store
            .write(|tx| {
                Ok(tx.execute(
                    "DELETE FROM tombstones WHERE run_id=?1",
                    [retry.run_id().unwrap()],
                )?)
            })
            .unwrap();
        assert_eq!(removed, 1);
    }
    sealed.push(seal(&f.rt));
    finish(&f, "after-the-retry");
    sealed.push(seal(&f.rt));
    let active = log(&f.rt).synced_lsn().sequence;
    let now = f.clock.now_ms();
    store
        .write(|tx| {
            crate::agent_move::release(tx, AGENT, "away", "elsewhere", now)?;
            let nothing = crate::agent_move::stream::Staged {
                agent: AGENT.into(),
                cut_id: "back".into(),
                counts: Default::default(),
                records: vec![],
            };
            crate::agent_move::activate(tx, AGENT, "back", &nothing, now)?.unwrap();
            Ok(())
        })
        .unwrap();
    assert!(store.read(|c| Ok(sql::history(c, &id)?.is_none())).unwrap());

    f.rt.enforce_deadlines().unwrap();
    let after = floor(&f.rt);
    assert_eq!(after.first_retained, active);
    for sequence in sealed {
        assert!(!segment(&f.root, after.log_epoch, sequence).exists());
    }
}
