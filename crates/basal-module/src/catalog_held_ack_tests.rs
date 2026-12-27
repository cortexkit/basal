use super::*;
use basal_host::test_support::logs::CapturedLogs;
use std::sync::mpsc::{self, Receiver, Sender};

const READ: &str = "catalog.install_generation";
const BLOB: &str = "catalog.read_blob";
const ACK: &str = "catalog.ack_activation";

fn trace(held: &Held) -> Vec<(String, Option<String>)> {
    lock(&held.transport.entorhinal.requests)
        .iter()
        .map(|request| {
            (
                request["method"].as_str().unwrap().into(),
                request["params"]["generation"].as_str().map(str::to_owned),
            )
        })
        .collect()
}

fn assert_trace(held: &Held, expected: &[(&str, Option<&str>)]) {
    let trace = trace(held);
    let trace: Vec<_> = trace
        .iter()
        .map(|(method, id)| (method.as_str(), id.as_deref()))
        .collect();
    assert_eq!(trace, expected);
}

fn pause_ack(held: &Held) -> (Receiver<()>, Sender<()>) {
    let (entered, waiting) = mpsc::channel();
    let (release, blocked) = mpsc::channel();
    let mut entered = Some(entered);
    *lock(&held.transport.observe_request) = Some(Box::new(move |method| {
        if method == ACK
            && let Some(entered) = entered.take()
        {
            entered.send(()).unwrap();
            blocked.recv_timeout(TIMEOUT).unwrap();
        }
    }));
    (waiting, release)
}

fn pause_read(held: &Held) -> (Receiver<()>, Sender<()>) {
    let (entered, waiting) = mpsc::channel();
    let (release, blocked) = mpsc::channel();
    *lock(&held.transport.entorhinal.delayed_read) = Some((entered, blocked));
    (waiting, release)
}

fn refuse(held: &Held, id: &str, code: &str) {
    lock(&held.transport.entorhinal.ack_replies).insert(
        id.into(),
        Err(WireError::Refused {
            code: code.into(),
            message: "synthetic ack refusal".into(),
        }),
    );
}

fn pending(held: &Held, package: &Value) -> Progress {
    publish(held, generation(G, false, std::slice::from_ref(package)));
    held.transport
        .entorhinal
        .ack_failures
        .store(1, Ordering::Release);
    let retry = step(&mut Refresh::default(), held, &Wake::default()).unwrap_err();
    assert!(matches!(
        retry.failure.as_ref(),
        Failure::Read(WireError::TimedOut(_))
    ));
    let pending = progress(held);
    assert_eq!(pending.committed_id.as_deref(), Some(G));
    assert!(pending.committed > pending.acked);
    assert_trace(held, &[(READ, None), (BLOB, None), (ACK, Some(G))]);
    lock(&held.transport.entorhinal.requests).clear();
    pending
}

#[test]
fn fresh_ready_ack_follows_durable_commit_and_ignores_old_removal_work() {
    let fixture = Fixture::new();
    let package = query_version(&fixture, 1);
    fixture.module.rt.store().write(|tx| {
        tx.execute_batch(
            "INSERT INTO outbox(at,kind,flow_id,body) VALUES
             (9,'run.removed','copied-flow','{\"run_id\":\"copied-run\",\"install_generation\":0}')",
        )?;
        Ok(())
    }).unwrap();
    let held = Held::open(fixture);
    held.transport
        .entorhinal
        .expected_pending_removals_at_ack
        .store(1, Ordering::Release);
    publish(&held, generation(G, false, &[package]));
    let (acknowledging, release) = pause_ack(&held);
    let worker = worker(&held);
    acknowledging.recv_timeout(TIMEOUT).unwrap();
    let committed = progress(&held);
    assert_eq!(committed.committed_id.as_deref(), Some(G));
    assert_eq!(committed.committed, committed.acked + 1);
    let identity = first_identity(&held);
    assert_eq!(identity.package, ID);
    assert_eq!(
        qualify(&held, &identity),
        Qualification::NoConfirmedGeneration
    );
    release.send(()).unwrap();
    wait_for(|| progress(&held).acked == committed.committed);

    worker.wake().marker();
    wait_for(|| count(&held, READ) == 2);
    drop(worker);
    assert_trace(
        &held,
        &[(READ, None), (BLOB, None), (ACK, Some(G)), (READ, None)],
    );
    held.module
        .rt
        .store()
        .read(|conn| {
            let removal = conn.query_row(
                "SELECT delivered_at, bus_published_at FROM outbox WHERE kind='run.removed'",
                [],
                |row| Ok((row.get::<_, Option<i64>>(0)?, row.get::<_, Option<i64>>(1)?)),
            )?;
            assert_eq!(removal, (None, None));
            Ok(())
        })
        .unwrap();
}

#[test]
fn empty_ready_target_acks_if_copied_installs_existed() {
    let fixture = Fixture::new();
    let package = query_version(&fixture, 1);
    seed(&fixture, "copied", &[package]);
    let held = Held::open(fixture);
    lock(&held.transport.entorhinal.requests).clear();
    publish(&held, generation(G, false, &[]));
    step(&mut Refresh::default(), &held, &Wake::default()).unwrap();
    assert_trace(&held, &[(READ, None), (ACK, Some(G))]);
    assert_eq!(progress(&held).acked, progress(&held).committed);
    assert_eq!(
        differences(&held).entries[0].absence,
        Some(Absence::Unconfirmed)
    );
}

#[test]
fn lost_ack_reply_restarts_with_one_read_and_one_retry_of_the_same_id() {
    let fixture = Fixture::new();
    let package = query_version(&fixture, 1);
    let held = Held::open(fixture);
    let pending = pending(&held, &package);
    let held = held.restart();
    let worker = worker(&held);
    wait_for(|| progress(&held).acked == pending.committed);
    drop(worker);
    assert_trace(&held, &[(READ, None), (ACK, Some(G))]);
    assert_eq!(progress(&held).committed, pending.committed);
}

#[test]
fn pending_ready_ack_requires_the_same_valid_closure_and_rows() {
    let fixture = Fixture::new();
    let package = query_version(&fixture, 1);
    let held = Held::open(fixture);
    let pending = pending(&held, &package);
    let mut refresh = Refresh::default();
    let wake = Wake::default();
    let valid = generation(G, false, &[package]);
    let identity = first_identity(&held);
    for mode in ["closure", "incarnation", "ambiguous", "kind", "missing row"] {
        let mut read = valid.clone();
        match mode {
            "closure" => read["ready"][0]["closure"][0]["archive_sha256"] = json!("0".repeat(64)),
            "incarnation" => {
                read["ready"][0]["closure"][0]["incarnation"] = json!("different");
                read["locked"][0]["incarnation"] = json!("different");
            }
            "missing row" => sql(
                &held,
                "DELETE FROM catalog_tool_policies; DELETE FROM catalog_installs",
            ),
            "ambiguous" => read["ready"].as_array_mut().unwrap().push(json!(false)),
            "kind" => read["ready"][0]["closure"][0]["kind"] = Value::Null,
            _ => unreachable!(),
        }
        publish(&held, read);
        step(&mut refresh, &held, &wake).unwrap();
        assert_eq!(progress(&held), pending, "{mode}");
        assert_eq!(
            qualify(&held, &identity),
            Qualification::NoConfirmedGeneration,
            "{mode}"
        );
        assert_trace(&held, &[(READ, None)]);
        lock(&held.transport.entorhinal.requests).clear();
    }
}

#[test]
fn already_active_pending_id_settles_and_confirms_without_another_install() {
    let fixture = Fixture::new();
    let package = query_version(&fixture, 1);
    let held = Held::open(fixture);
    let pending = pending(&held, &package);
    let identity = first_identity(&held);
    publish(&held, generation(G, true, &[package]));
    step(&mut Refresh::default(), &held, &Wake::default()).unwrap();
    assert_trace(&held, &[(READ, None)]);
    let settled = progress(&held);
    assert_eq!(settled.committed, pending.committed);
    assert_eq!(settled.acked, pending.committed);
    assert!(
        matches!(qualify(&held, &identity), Qualification::Qualified(at) if at.id == G && at.sequence == settled.committed)
    );
}

#[test]
fn vanished_pending_id_is_never_sent_even_when_replaced() {
    for active in [true, false] {
        let fixture = Fixture::new();
        let package = query_version(&fixture, 1);
        let next = query_version(&fixture, 2);
        let held = Held::open(fixture);
        let pending = pending(&held, &package);
        let mut refresh = Refresh::default();
        let wake = Wake::default();
        publish(
            &held,
            json!({"generation":12,"active":null,"ready":[],"locked":[]}),
        );
        step(&mut refresh, &held, &wake).unwrap();
        assert_eq!(progress(&held), pending);

        if !active {
            refuse(&held, H, "activation_blocked");
        }
        publish(&held, generation(H, active, &[next]));
        step(&mut refresh, &held, &wake).unwrap();
        let replacement = progress(&held);
        assert_eq!(replacement.committed_id.as_deref(), Some(H));
        assert_eq!(replacement.committed, pending.committed + 1);
        assert_eq!(
            replacement.acked,
            if active {
                replacement.committed
            } else {
                pending.acked
            }
        );
        let mut expected = vec![(READ, None), (READ, None), (BLOB, None)];
        if !active {
            expected.push((ACK, Some(H)));
        }
        assert_trace(&held, &expected);
    }
}

fn clear_durable_hold(held: &Held) {
    sql(
        held,
        "DELETE FROM meta WHERE key IN ('restore.at_rest','restore.local_initialization');
         DELETE FROM restored_programs",
    );
    assert!(!matches!(
        held.module.rt.store().restore_hold(),
        RestoreHold::Absent
    ));
}

#[test]
fn a_changed_run_while_reading_requires_a_fresh_read() {
    let fixture = Fixture::new();
    let package = query_version(&fixture, 1);
    let held = Held::open(fixture);
    let pending = pending(&held, &package);
    let (reading, release) = pause_read(&held);
    let worker = worker(&held);
    reading.recv_timeout(TIMEOUT).unwrap();

    restore_at_rest::prepare(
        held.module.rt.store(),
        restore_at_rest::Inputs {
            run_id: "different-run",
            this_computer: false,
            restored_at_ms: FIXTURE_START_MS - 1,
            read_at_ms: FIXTURE_START_MS,
        },
    )
    .unwrap();
    publish(
        &held,
        json!({"generation":12,"active":null,"ready":[],"locked":[]}),
    );
    release.send(()).unwrap();
    wait_for(|| count(&held, READ) == 2);
    drop(worker);
    assert_trace(&held, &[(READ, None), (READ, None)]);
    let after = progress(&held);
    assert_eq!(after.committed_id, None);
    assert_eq!(after.committed, pending.committed);
    assert_eq!(after.acked, pending.committed);
}

#[test]
fn release_during_the_read_does_not_ack_from_the_cached_hold() {
    let fixture = Fixture::new();
    let package = query_version(&fixture, 1);
    let held = Held::open(fixture);
    let pending = pending(&held, &package);
    let (reading, release) = pause_read(&held);
    let worker = worker(&held);
    reading.recv_timeout(TIMEOUT).unwrap();
    clear_durable_hold(&held);
    release.send(()).unwrap();
    drop(worker);
    assert_trace(&held, &[(READ, None)]);
    assert_eq!(progress(&held), pending);
}

#[tokio::test]
async fn release_after_commit_but_before_the_ack_guard_prevents_a_send() {
    let fixture = Fixture::new();
    let package = query_version(&fixture, 1);
    let held = Held::open(fixture);
    publish(&held, generation(G, false, &[package]));
    let (downloading, release_blob) = held.block_blob();
    let worker = worker(&held);
    tokio::time::timeout(TIMEOUT, downloading)
        .await
        .unwrap()
        .unwrap();
    // The target has passed preflight. Park the worker at the findings lock
    // it takes between this first commit and the durable ack check.
    let findings = lock(&held.module.catalog_findings);
    release_blob.send(()).unwrap();
    wait_for(|| progress(&held).committed_id.as_deref() == Some(G));
    let committed = progress(&held);
    clear_durable_hold(&held);
    drop(findings);
    drop(worker);
    assert_eq!(progress(&held), committed);
    assert_trace(&held, &[(READ, None), (BLOB, None)]);
}

#[test]
fn release_during_the_send_prevents_local_settlement() {
    let fixture = Fixture::new();
    let package = query_version(&fixture, 1);
    let held = Held::open(fixture);
    publish(&held, generation(G, false, &[package]));
    let (acknowledging, release) = pause_ack(&held);
    let worker = worker(&held);
    acknowledging.recv_timeout(TIMEOUT).unwrap();
    let committed = progress(&held);
    clear_durable_hold(&held);
    release.send(()).unwrap();
    drop(worker);
    assert_eq!(progress(&held), committed);
    assert_trace(&held, &[(READ, None), (BLOB, None), (ACK, Some(G))]);
}

#[test]
fn held_ack_refusals_reread_after_increasing_delays_without_settling() {
    for code in ["plan_stale", "invalid_transition", "caller_forbidden"] {
        let fixture = Fixture::new();
        let package = query_version(&fixture, 1);
        let held = Held::open(fixture);
        let pending = pending(&held, &package);
        refuse(&held, G, code);

        let events = Arc::new(Mutex::new(Vec::new()));
        let worker_events = events.clone();
        let mut captured = None;
        let mut seen = 0;
        *lock(&held.transport.observe_request) = Some(Box::new(move |method| {
            // Capture on the install worker, not other tests' retry threads.
            let logs = captured.get_or_insert_with(CapturedLogs::new);
            let logs = lock(&logs.0);
            let mut events = lock(&worker_events);
            for (_, fields) in &logs[seen..] {
                if fields.contains("retrying held install refresh") {
                    let delay = fields.split(';').find(|f| f.starts_with("delay=")).unwrap();
                    events.push(delay.to_owned());
                }
            }
            seen = logs.len();
            events.push(method.to_owned());
        }));
        let worker = worker(&held);
        let expected = [
            READ,
            ACK,
            "delay=250ms",
            READ,
            ACK,
            "delay=500ms",
            READ,
            ACK,
        ];
        wait_for(|| lock(&events).len() >= expected.len());
        drop(worker);
        assert_eq!(&lock(&events)[..expected.len()], expected, "{code}");
        assert_eq!(progress(&held), pending, "{code}");
    }
}

#[test]
fn activation_blocked_marker_read_cannot_use_a_status_push_that_arrived_mid_read() {
    let fixture = Fixture::new();
    let package = query_version(&fixture, 1);
    let held = Held::open(fixture);
    publish(&held, generation(G, false, &[package]));
    refuse(&held, G, "activation_blocked");
    let (opens, opened) = mpsc::channel();
    let (status, stream) = tokio::sync::mpsc::unbounded_channel();
    *lock(&held.transport.entorhinal.status_watch) = Some(StatusWatchPeer {
        opens,
        streams: VecDeque::from([stream]),
    });
    let worker = worker(&held);
    assert_eq!(opened.recv_timeout(TIMEOUT).unwrap(), None);
    wait_for(|| {
        lock(&held.module.catalog_findings)
            .activation_blocked
            .is_some()
    });
    assert!(progress(&held).committed > progress(&held).acked);

    let wake = worker.wake();
    let (reading, release) = pause_read(&held);
    wake.marker();
    reading.recv_timeout(TIMEOUT).unwrap();
    status
        .send(StatusNotice::Changes {
            token: "next-status".into(),
        })
        .unwrap();
    wait_for(|| lock(&wake.pending).status_revision == 1);
    release.send(()).unwrap();
    wait_for(|| count(&held, ACK) == 2);
    wait_for(|| {
        matches!(
            &lock(&held.module.catalog_findings).activation_blocked,
            Some((_, 1))
        )
    });

    wake.marker();
    wait_for(|| count(&held, READ) == 4);
    drop(worker);
    assert_trace(
        &held,
        &[
            (READ, None),
            (BLOB, None),
            (ACK, Some(G)),
            (READ, None),
            (READ, None),
            (ACK, Some(G)),
            (READ, None),
        ],
    );
    assert!(progress(&held).committed > progress(&held).acked);
}
