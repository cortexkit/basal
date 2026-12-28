use super::*;

#[test]
fn restored_home_wait_leaves_due_and_planned_fires_untouched_in_the_writer() {
    let f = Fixture::new("restored-planning");
    f.scheduled("waiting");
    f.scheduled("future");
    f.schema();
    f.planned("waiting", "already-planned", 1000);
    f.store
        .write(|tx| {
            tx.execute_batch(
                "UPDATE flows SET owner='agent_a';
             UPDATE schedules SET next_due_ms=200000,updated_at=500000 WHERE flow_id='future';
             INSERT INTO meta VALUES ('restore.home.wait:agent_a','restored');",
            )?;
            Ok(())
        })
        .unwrap();
    let no_writer = f.path(Arc::new(CrashOn {
        boundary: Boundary::AdmissionCommitted,
        after: 1,
        seen: AtomicUsize::new(0),
    }));
    assert!(tick(&no_writer, 61_000).unwrap().planned.is_empty());

    // Unrelated due work opens the writer. Quarantine must pick the same
    // eligible fire as admission, not the older one belonging to the wait.
    f.scheduled("other");
    f.planned("other", "corrupt", i64::MAX);
    let path = f.path(Arc::new(NoHooks));
    let report = tick(&path, 61_000).unwrap();
    assert_eq!(report.planned.len(), 1);
    assert_eq!(report.planned[0].flow_id, "other");
    assert_eq!(report.new_runs().len(), 1);
    f.store
        .read(|c| {
            assert_eq!(
                c.query_row("SELECT flow_id FROM schedule_dropped", [], |r| r
                    .get::<_, String>(0))?,
                "other"
            );
            assert_eq!(
                c.query_row("SELECT trigger_id FROM schedule_fires", [], |r| r
                    .get::<_, String>(0))?,
                "already-planned"
            );
            assert_eq!(
                c.query_row(
                    "SELECT next_due_ms FROM schedules WHERE flow_id='waiting'",
                    [],
                    |r| r.get::<_, i64>(0)
                )?,
                61_000
            );
            assert_eq!(
                c.query_row(
                    "SELECT updated_at FROM schedules WHERE flow_id='future'",
                    [],
                    |r| r.get::<_, i64>(0)
                )?,
                500_000
            );
            assert!(!c.query_row(
                "SELECT EXISTS(SELECT 1 FROM rate_windows WHERE flow_id='waiting')",
                [],
                |r| r.get::<_, bool>(0)
            )?);
            Ok(())
        })
        .unwrap();

    f.store
        .write(|tx| crate::restore_at_rest::home_wait::clear_in_tx(tx, "agent_a"))
        .unwrap();
    let report = tick(&path, 61_000).unwrap();
    assert_eq!(report.planned.len(), 1);
    assert_eq!(report.planned[0].flow_id, "waiting");
    assert!(
        report
            .admitted
            .iter()
            .any(|fire| fire.trigger_id == "already-planned"
                && matches!(fire.admission, Admission::Admitted { .. }))
    );
    assert_eq!(f.count("schedule_fires"), 0);
}

#[test]
fn restored_home_wait_queues_events_but_does_not_block_an_unrelated_backlog() {
    let f = Fixture::new("restored-backlog");
    f.event("waiting-event");
    f.schema();
    f.store
        .write(|tx| {
            tx.execute_batch(
                "UPDATE flows SET owner=NULL WHERE flow_id='waiting-event';
             UPDATE installs SET author='agent_a' WHERE flow_id='waiting-event';
             INSERT INTO meta VALUES ('restore.home.wait:agent_a','restored');",
            )?;
            Ok(())
        })
        .unwrap();
    let path = f.path(Arc::new(NoHooks));
    let report = path
        .admit_events(&[notice(1)], &ctx(100), || Ok(()))
        .unwrap();
    assert_eq!((report.admitted, report.queued), (0, 1));
    let no_writer = f.path(Arc::new(CrashOn {
        boundary: Boundary::AdmissionCommitted,
        after: 1,
        seen: AtomicUsize::new(0),
    }));
    assert_eq!(no_writer.drain_event_backlog(&ctx(100)).unwrap(), 0);

    f.event("other-event");
    f.store
        .write(|tx| admission::set_draining(tx, true))
        .unwrap();
    let report = path
        .admit_events(&[notice(2)], &ctx(100), || Ok(()))
        .unwrap();
    assert_eq!((report.admitted, report.queued), (0, 2));
    f.store
        .write(|tx| admission::set_draining(tx, false))
        .unwrap();
    assert_eq!(path.drain_event_backlog(&ctx(100)).unwrap(), 1);
    f.store
        .read(|c| {
            let states = c
                .prepare(
                    "SELECT flow_id || ':' || state FROM event_receipts ORDER BY flow_id, rowid",
                )?
                .query_map([], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert_eq!(
                states,
                [
                    "other-event:admitted",
                    "waiting-event:backlog",
                    "waiting-event:backlog"
                ]
            );
            assert!(!c.query_row(
                "SELECT EXISTS(SELECT 1 FROM rate_windows WHERE flow_id='waiting-event')",
                [],
                |r| r.get::<_, bool>(0)
            )?);
            Ok(())
        })
        .unwrap();

    f.store
        .write(|tx| crate::restore_at_rest::home_wait::clear_in_tx(tx, "agent_a"))
        .unwrap();
    assert_eq!(path.drain_event_backlog(&ctx(100)).unwrap(), 2);
}
