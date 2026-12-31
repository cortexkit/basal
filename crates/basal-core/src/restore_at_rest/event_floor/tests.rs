use std::{path::PathBuf, sync::Arc};

use basal_host::{EventBody, EventDecl, EventOrigin, MockCatalog, mock::MockHost};
use rusqlite::Connection;
use serde_json::json;

use super::*;
use crate::events::{Notice, Report};
use crate::{
    Actor, Clock, Config, CoreError, Durability, InstallGate, InstallRequest, NoHooks, Runtime,
    Store, admission,
};

const RELEASE: i64 = 120_000;
const SETBACK: i64 = 1_000;

struct Fixture {
    rt: Runtime,
    // Drop after Runtime so no open store handle prevents cleanup on Windows.
    _scratch: Scratch,
}

struct Scratch(PathBuf);

impl Drop for Scratch {
    fn drop(&mut self) {
        let result = std::fs::remove_dir_all(&self.0);
        if !std::thread::panicking() {
            result.unwrap();
        }
    }
}

impl Fixture {
    fn new(name: &str, now: i64) -> Self {
        let root = crate::test_support::timestamp_scratch("restore-event-floor", name);
        let store = Arc::new(Store::open(root.join("core.db"), Durability::throwaway()).unwrap());
        let catalog = MockCatalog::standard();
        catalog.set_event(
            "source",
            "changed",
            1,
            EventDecl {
                headers: Vec::new(),
                origin: EventOrigin::External,
                body: EventBody::Inline,
            },
        );
        let rt = Runtime::new(
            store,
            Arc::new(MockHost::new()),
            Arc::new(catalog),
            Arc::new(NoHooks),
            None,
            Config {
                clock: Clock::manual(now),
                install_gate: InstallGate::Off,
                ..Config::default()
            },
        )
        .unwrap();
        Self {
            rt,
            _scratch: Scratch(root),
        }
    }

    fn approve(&self, flow: &str) {
        let installed = self.rt.install(&InstallRequest {
            script: "return 1;".into(),
            manifest: json!({
                "id": flow, "version": 1, "purpose": "Test event admission",
                "explanation": "A synthetic event subscriber that does not read the event body.",
                "trigger": {"events": [{"module": "source", "name": "changed", "version": 1}]},
            }).to_string(),
            author: "operator".into(),
            loop_override: false,
        }).unwrap();
        self.rt
            .approve(flow, 1, &installed.code_hash, &format!("approve-{flow}"))
            .unwrap();
    }

    fn release(&self, cutoff: i64) {
        self.rt.store().write(|tx| record(tx, cutoff)).unwrap();
    }

    fn draining(&self, on: bool) {
        self.rt
            .store()
            .write(|tx| admission::set_draining(tx, on))
            .unwrap();
    }

    fn read<T>(&self, f: impl FnOnce(&Connection) -> Result<T>) -> T {
        self.rt.store().read(f).unwrap()
    }

    fn first_approval(&self, flow: &str) -> i64 {
        self.read(|c| {
            Ok(c.query_row(
                "SELECT first_approved_at FROM flows WHERE flow_id=?1",
                [flow],
                |r| r.get(0),
            )?)
        })
    }

    fn receipts(&self, flow: &str) -> Vec<(String, String)> {
        self.read(|c| {
            Ok(c.prepare(
                "SELECT event_key,state FROM event_receipts WHERE flow_id=?1 ORDER BY rowid",
            )?
            .query_map([flow], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<rusqlite::Result<_>>()?)
        })
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.rt.quiesce();
    }
}

fn notice(key: &str, broker_ms: i64) -> Notice {
    Notice {
        subject: "ck.account.event.source.changed.v1".into(),
        event_key: key.into(),
        digest: "a".repeat(64),
        headers: Default::default(),
        published_at_ms: broker_ms,
    }
}

#[test]
fn resume_after_clock_setback_takes_fresh_events_but_not_old_or_copied_events() {
    let f = Fixture::new("resume", RELEASE);
    f.approve("restored");
    assert!(
        f.rt.disable_flow("restored", &Actor::Operator("test".into()), "paused")
            .unwrap()
    );
    f.release(RELEASE);
    let copied = notice("copied", RELEASE + 1);
    f.rt.store()
        .write(|tx| {
            tx.execute(
                "INSERT INTO event_receipts(flow_id,subject,event_key,notice,state,received_at)
             VALUES('restored',?1,?2,?3,'refused',?4)",
                params![
                    copied.subject,
                    copied.event_key,
                    serde_json::to_string(&copied).unwrap(),
                    RELEASE
                ],
            )?;
            Ok(())
        })
        .unwrap();
    assert_eq!(f.first_approval("restored"), RELEASE);

    f.rt.config().clock.set(SETBACK);
    assert!(
        f.rt.enable_flow_as("restored", &Actor::Operator("test".into()))
            .unwrap()
    );
    f.approve("ordinary");
    // Publish times are broker evidence, not the order of delivery in this batch.
    let report =
        f.rt.admit_events(&[
            notice("undated", 0),
            notice("negative", -1),
            notice("fresh", SETBACK + 1),
            notice("ordinary-equal", SETBACK),
            notice("before", SETBACK - 1),
            notice("same-ms", SETBACK),
            copied,
        ])
        .unwrap();
    assert_eq!(
        report,
        Report {
            skipped_before_install: 8,
            matched: 6,
            admitted: 5,
            duplicate: 1,
            ..Report::default()
        }
    );
    assert_eq!(f.first_approval("restored"), SETBACK - 1);
    assert_eq!(
        f.receipts("restored"),
        [
            ("copied".into(), "refused".into()),
            ("fresh".into(), "admitted".into())
        ]
    );
    assert_eq!(
        f.receipts("ordinary")
            .into_iter()
            .map(|(key, _)| key)
            .collect::<Vec<_>>(),
        ["fresh", "ordinary-equal", "same-ms", "copied"]
    );
}

#[test]
fn live_clock_setback_accepts_one_older_notice_and_keeps_copied_receipts() {
    let f = Fixture::new("in-process-clock-setback", RELEASE);
    f.approve("restored");
    let copied = notice("copied", RELEASE + 1);
    assert_eq!(
        f.rt.admit_events(std::slice::from_ref(&copied))
            .unwrap()
            .admitted,
        1
    );
    f.release(RELEASE);

    let now = SETBACK + 2;
    f.rt.config().clock.set(now);
    let fresh = notice("fresh-after-release", SETBACK + 1);
    let report = f.rt.admit_events(std::slice::from_ref(&fresh)).unwrap();
    assert_eq!(
        report.admitted, 1,
        "fresh broker event rejected after clock correction: {report:?}"
    );
    let report =
        f.rt.admit_events(&[fresh, notice("same-ms", now), notice("undated", 0), copied])
            .unwrap();
    assert_eq!((report.admitted, report.duplicate), (0, 1));
    assert_eq!(report.skipped_before_install, 3);

    f.rt.store()
        .write(|tx| {
            assert_eq!(restore::floor(tx, &restore::key("restored"))?, Some(now));
            assert_eq!(correct_flow(tx, "restored", RELEASE + 1)?, Some(RELEASE));
            Ok(())
        })
        .unwrap();
}

#[test]
fn startup_lowers_future_floors_without_changing_past_floors() {
    let f = crate::runtime_authorization_regressions::TestRuntime::with_config(
        Config {
            clock: Clock::manual(RELEASE),
            ..Config::default()
        },
        |_| Arc::new(MockHost::new()),
    );
    f.rt.store()
        .write(|tx| {
            crate::restore_at_rest::binding::save_meta(
                tx,
                &restore::key("future"),
                &RELEASE.to_string(),
            )?;
            crate::restore_at_rest::binding::save_meta(
                tx,
                &restore::key("past"),
                &(SETBACK - 1).to_string(),
            )?;
            Ok(())
        })
        .unwrap();
    f.rt.config().clock.set(SETBACK);
    let f = f.restart();
    f.rt.store()
        .write(|tx| {
            assert_eq!(restore::floor(tx, &restore::key("future"))?, Some(SETBACK));
            assert_eq!(
                restore::floor(tx, &restore::key("past"))?,
                Some(SETBACK - 1)
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn backlog_uses_broker_time_not_receipt_time_or_queue_order() {
    let f = Fixture::new("backlog", SETBACK);
    f.approve("restored");
    f.draining(true);
    f.rt.config().clock.set(RELEASE + 100);
    // All three arrive after the cutoff on the local clock, and the newest
    // broker timestamp is delivered first. The timestamp is not an arrival ID.
    assert_eq!(
        f.rt.admit_events(&[
            notice("fresh", RELEASE + 1),
            notice("before", RELEASE - 1),
            notice("same-ms", RELEASE),
        ])
        .unwrap()
        .queued,
        3
    );
    f.release(RELEASE);
    f.draining(false);
    assert_eq!(f.rt.drain_event_backlog().unwrap(), 1);
    assert_eq!(
        f.receipts("restored"),
        [
            ("fresh".into(), "admitted".into()),
            ("before".into(), "refused".into()),
            ("same-ms".into(), "refused".into()),
        ]
    );
    assert_eq!(f.rt.flow_health().unwrap()[0].skipped_before_install, 2);
}

#[test]
fn undated_is_not_evidence_even_above_a_negative_floor() {
    let f = Fixture::new("negative-floor", SETBACK);
    f.approve("restored");
    f.rt.store()
        .write(|tx| {
            tx.execute(
                "UPDATE flows SET first_approved_at=-20 WHERE flow_id='restored'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    f.release(-9);
    let report =
        f.rt.admit_events(&[
            notice("undated", 0),
            notice("before", -10),
            notice("same-ms", -9),
            notice("fresh", 1),
        ])
        .unwrap();
    assert_eq!((report.skipped_before_install, report.admitted), (3, 1));
    assert_eq!(
        f.receipts("restored"),
        [("fresh".into(), "admitted".into())]
    );
}

#[test]
fn recording_includes_removed_flows_and_pending_first_use_and_rolls_back() {
    let f = Fixture::new("record", SETBACK);
    f.approve("removed");
    assert!(f.rt.uninstall_flow("removed").unwrap());
    f.rt.store()
        .write(|tx| {
            tx.execute(
                "INSERT INTO catalog_copies(flow_id,package,agent_id,intent,intent_seq)
             VALUES ('first-use','pending-package','agent-a','on',1)",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    assert!(f.read(|c| Ok(c.query_row(
        "SELECT NOT EXISTS(SELECT 1 FROM flows WHERE flow_id='first-use')",
        [],
        |r| r.get::<_, bool>(0)
    )?)));

    let values = || {
        f.read(|c| {
            Ok(c.prepare(
                "SELECT key,value FROM meta WHERE key GLOB 'restore.event_floor:*' ORDER BY key",
            )?
            .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?)
        })
    };
    let expected =
        |cutoff: i64| ["first-use", "removed"].map(|id| (restore::key(id), cutoff.to_string()));
    assert!(values().is_empty());
    f.release(-9);
    assert_eq!(values(), expected(-9));
    f.release(-20);
    assert_eq!(values(), expected(-20));
    f.rt.config().clock.set(RELEASE);
    f.release(RELEASE);
    assert_eq!(values(), expected(RELEASE));

    let rollback = CoreError::Invalid("cancel release transaction".into());
    assert_eq!(
        f.rt.store().write(|tx| {
            record(tx, i64::MAX)?;
            Err::<(), _>(rollback.clone())
        }),
        Err(rollback)
    );
    assert_eq!(values(), expected(RELEASE));

    // A later installation with the same flow ID inherits the recorded floor.
    f.approve("first-use");
    let report =
        f.rt.admit_events(&[notice("old", RELEASE), notice("fresh", RELEASE + 1)])
            .unwrap();
    assert_eq!((report.skipped_before_install, report.admitted), (1, 1));
    assert_eq!(
        f.receipts("first-use"),
        [("fresh".into(), "admitted".into())]
    );
}

#[test]
fn malformed_floors_refuse_matching_live_and_queued_notices() {
    use rusqlite::types::Value;

    let f = Fixture::new("malformed", SETBACK);
    f.approve("restored");
    f.draining(true);
    assert_eq!(
        f.rt.admit_events(&[notice("queued", RELEASE + 1)])
            .unwrap()
            .queued,
        1
    );
    f.draining(false);
    f.release(RELEASE);

    for (index, malformed) in [
        Value::Text("not a cutoff".into()),
        Value::Text("+1".into()),
        Value::Text("01".into()),
        Value::Text("9223372036854775808".into()),
        Value::Blob(b"1".to_vec()),
    ]
    .into_iter()
    .enumerate()
    {
        f.rt.store()
            .write(|tx| {
                tx.execute(
                    "UPDATE meta SET value=?2 WHERE key=?1",
                    params![restore::key("restored"), malformed],
                )?;
                Ok(())
            })
            .unwrap();
        let mut unrelated = notice("unrelated", RELEASE + 1);
        unrelated.subject = "ck.account.event.source.unrelated.v1".into();
        assert_eq!(
            f.rt.admit_events(&[unrelated, notice(&format!("live-{index}"), RELEASE + 1)])
                .unwrap(),
            Report::default()
        );
    }
    assert_eq!(f.rt.drain_event_backlog().unwrap(), 0);
    assert_eq!(
        f.receipts("restored"),
        [("queued".into(), "refused".into())]
    );
    let errors = f.read(|c| {
        Ok(c.prepare(
            "SELECT json_extract(detail,'$.error') FROM audit WHERE action='event.corrupt'",
        )?
        .query_map([], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?)
    });
    assert_eq!(
        errors,
        ["corrupt store value: invalid restore event floor"; 6]
    );
}
