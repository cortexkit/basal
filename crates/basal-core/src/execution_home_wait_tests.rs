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
fn restored_home_wait_keeps_due_times_until_their_normal_missed_policy_can_run() {
    let f = Fixture::new("restored-missed-due");
    let at = 61_000;
    let late = 182_000;
    let stamp = |ms| Timestamp::from_millisecond(ms).unwrap();
    let manifest = json!({
        "id":"once-job","version":1,"purpose":"Test a one-shot timer.",
        "explanation":"Exercises how a live one-shot handles a late arrival.",
        "trigger":{"schedule":{"at":"$params.at","missed":"once"}},
        "params":{"at":{"type":"timestamp","max_ahead":"7d"}},
        "template":{"max_per_agent":4,"max_lifetime":"7d"},"sinks":[{"kind":"wait"}]
    });
    f.rt.register_approved_package_fixture("return true;", &manifest.to_string())
        .unwrap();
    let instance =
        f.rt.instantiate(
            "once-job",
            1,
            "BASAL",
            &json!({"at":stamp(at).to_string()}),
            "1h",
        )
        .unwrap();
    let once_id = instance["flow_id"].as_str().unwrap();
    f.approve(
        "skip",
        1,
        1,
        json!({"schedule":{"interval":"1m","missed":"skip"}}),
    );
    f.schema();
    f.store
        .write(|tx| {
            tx.execute_batch(
                "UPDATE flows SET owner='agent_a';
             INSERT INTO meta VALUES ('restore.home.wait:agent_a','restored');",
            )?;
            assert!(
                schedule::tick::plan_flow(tx, once_id, stamp(late), &SchedulerConfig::default())?
                    .is_none()
            );
            Ok(())
        })
        .unwrap();
    let path = f.path(Arc::new(NoHooks));
    let writes = f.store.write_transactions_for_test();
    assert!(tick(&path, late).unwrap().planned.is_empty());
    assert_eq!(f.store.write_transactions_for_test(), writes);

    f.scheduled("other");
    let report = tick(&path, late).unwrap();
    assert_eq!(report.planned.len(), 1);
    assert_eq!(report.planned[0].flow_id, "other");
    f.store
        .read(|c| {
            for flow in [once_id, "skip"] {
                let row = schedule::table::load(c, flow)?.unwrap();
                assert_eq!(row.next_due, Some(stamp(at)));
                assert_eq!(row.last_fired_due, None);
            }
            let touched: bool = c.query_row(
                "SELECT EXISTS(SELECT 1 FROM trigger_inbox WHERE flow_id IN (?1,'skip'))
                OR EXISTS(SELECT 1 FROM rate_windows WHERE flow_id IN (?1,'skip'))
                OR EXISTS(SELECT 1 FROM schedule_dropped)",
                [once_id],
                |r| r.get(0),
            )?;
            assert!(!touched);
            Ok(())
        })
        .unwrap();
    assert!(!f.rt.has_open_cards().unwrap());

    f.store
        .write(|tx| crate::restore_at_rest::home_wait::clear_in_tx(tx, "agent_a"))
        .unwrap();
    let report = tick(&path, late).unwrap();
    let [once, skip] = report.planned.as_slice() else {
        panic!("expected both due schedules")
    };
    assert_eq!(once.flow_id, once_id);
    assert_eq!(once.next_due, None);
    assert_eq!(once.fires.len(), 1);
    assert_eq!(once.fires[0].due, stamp(at));
    assert_eq!(once.fires[0].payload["catch_up"]["policy"], "once");
    assert_eq!(skip.flow_id, "skip");
    assert_eq!(skip.next_due, Some(stamp(241_000)));
    assert_eq!(skip.fires.len(), 1);
    assert_eq!(skip.fires[0].due, stamp(181_000));
    assert!(skip.fires[0].payload.get("catch_up").is_none());
    assert_eq!(report.new_runs().len(), 2);
    let repeat = tick(&path, late).unwrap();
    assert!(repeat.planned.is_empty());
    assert!(repeat.new_runs().is_empty());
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

#[test]
fn restored_home_wait_keeps_queue_bounds_and_instance_expiry() {
    let f = Fixture::new("restored-expiry");
    f.event("event");
    f.scheduled("timer");
    f.schema();
    f.store
        .write(|tx| {
            tx.execute_batch(
                "UPDATE flows SET owner='agent_a';
             INSERT INTO template_instances(flow_id,params,grant_guards,expires_at)
                 VALUES ('event','{}','[]',80000), ('timer','{}','[]',80000);
             INSERT INTO meta VALUES ('restore.home.wait:agent_a','restored');",
            )?;
            Ok(())
        })
        .unwrap();
    let path = f.path(Arc::new(NoHooks));
    let notices = (1..=events::BACKLOG_BOUND as u64 + 1)
        .map(notice)
        .collect::<Vec<_>>();
    let report = path.admit_events(&notices, &ctx(100), || Ok(())).unwrap();
    assert_eq!(
        (report.admitted, report.queued, report.overflow),
        (0, events::BACKLOG_BOUND, 1)
    );
    assert_eq!(f.count("rate_windows"), 0);
    assert!(tick(&path, 61_000).unwrap().planned.is_empty());

    let expired = 80_000;
    assert!(tick(&path, expired).unwrap().new_runs().is_empty());
    assert_eq!(
        path.drain_event_backlog(&AdmitContext {
            now_ms: expired,
            ..ctx(100)
        })
        .unwrap(),
        0
    );
    f.store
        .read(|c| {
            assert_eq!(
                schedule::table::load(c, "timer")?.unwrap().state,
                schedule::table::ScheduleState::Disabled
            );
            assert_eq!(
                c.query_row(
                    "SELECT count(*) FROM template_instances WHERE expiry_notified=1",
                    [],
                    |r| r.get::<_, i64>(0)
                )?,
                2
            );
            assert_eq!(
                c.query_row(
                    "SELECT count(*) FROM event_receipts WHERE state='backlog'",
                    [],
                    |r| r.get::<_, i64>(0)
                )?,
                0
            );
            assert!(crate::restore_at_rest::home_wait::contains(c, "agent_a")?);
            Ok(())
        })
        .unwrap();
    f.store
        .write(|tx| crate::restore_at_rest::home_wait::clear_in_tx(tx, "agent_a"))
        .unwrap();
    assert!(tick(&path, expired).unwrap().new_runs().is_empty());
    assert_eq!(f.count("live_runs"), 0);
}
