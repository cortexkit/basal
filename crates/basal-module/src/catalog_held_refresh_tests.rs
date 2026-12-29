use super::*;
use crate::catalog_consumer::held_refresh::Refresh;
use basal_core::catalog_consumer::held::release::{
    Absence, PackageIdentity, Qualification, ReleaseDifferences, SelectionState,
};

#[path = "catalog_held_ack_tests.rs"]
mod ack_cases;

const RUN: &str = "catalog-held-review";
const G: &str = "generation:install:g";
const H: &str = "generation:install:h";

fn publish(held: &Held, raw: Value) {
    *lock(&held.transport.entorhinal.generation) = raw;
}

fn step(refresh: &mut Refresh, held: &Held, wake: &Wake) -> Result<(), Retry> {
    refresh.read_and_apply(
        &held.module.rt,
        held.transport.as_ref(),
        &held.module.catalog_findings,
        wake,
    )
}

fn worker(held: &Held) -> Worker {
    Worker::start(
        held.module.rt.clone(),
        held.transport.clone(),
        held.module.catalog_findings.clone(),
        None,
        &held.module.fatal,
    )
}

fn on_wire(package: &Value) -> Value {
    let mut entry = package.clone();
    entry["incarnation"] = json!(INCARNATION);
    entry
}

pub(super) fn generation(id: &str, active: bool, packages: &[Value]) -> Value {
    let target = json!({
        "generation_id": id,
        "consumers": ["basal", "another-module"],
        "state": if active { "active" } else { "ready" },
        "closure": packages.iter().map(on_wire).collect::<Vec<_>>(),
    });
    let locked: Vec<_> = packages
        .iter()
        .filter(|p| p["root"] == true)
        .map(|p| json!({"name": p["name"], "incarnation": INCARNATION}))
        .collect();
    if active {
        json!({"generation": 11, "active": target, "ready": [], "locked": locked})
    } else {
        json!({"generation": 11, "active": null, "ready": [target], "locked": locked})
    }
}

fn count(held: &Held, method: &str) -> usize {
    lock(&held.transport.entorhinal.requests)
        .iter()
        .filter(|v| v["method"] == method)
        .count()
}

fn sql(held: &Held, statement: &str) {
    held.module
        .rt
        .store()
        .write(|tx| Ok(tx.execute_batch(statement)?))
        .unwrap();
}

fn progress(held: &Held) -> Progress {
    held.module.rt.catalog_progress().unwrap()
}

fn differences(held: &Held) -> ReleaseDifferences {
    let store = held.module.rt.store();
    store
        .read(|conn| store.held_catalog_differences(conn, RUN))
        .unwrap()
        .unwrap()
}

fn qualify(held: &Held, identity: &PackageIdentity) -> Qualification {
    let store = held.module.rt.store();
    store
        .write(|tx| store.held_catalog_qualification(tx, RUN, identity))
        .unwrap()
}

fn first_identity(held: &Held) -> PackageIdentity {
    let changes = differences(held);
    changes.entries[0].latest.as_ref().unwrap().identity.clone()
}

fn assert_no_ack(held: &Held) {
    assert_eq!(count(held, "catalog.ack_activation"), 0);
}

#[test]
fn invalid_marker_suppresses_generation_reads() {
    let fixture = Fixture::new();
    let package = query_version(&fixture, 1);
    let held = Held::open(fixture);
    publish(&held, generation(G, false, &[package]));
    let mut refresh = Refresh::default();
    let wake = Wake::default();
    for corrupt in [
        "UPDATE meta SET value='{}' WHERE key='restore.catalog'",
        "DELETE FROM meta WHERE key='restore.catalog'",
    ] {
        sql(&held, corrupt);
        let before = held.module.rt.store().write_transactions_for_test();
        step(&mut refresh, &held, &wake).unwrap();
        assert_eq!(held.module.rt.store().write_transactions_for_test(), before);
    }
    assert_eq!(count(&held, "catalog.install_generation"), 0);
    assert_eq!(count(&held, "catalog.read_blob"), 0);
    assert_no_ack(&held);
}

#[test]
fn ready_envelopes_cannot_turn_malformed_entries_into_empty_install_sets() {
    let fixture = Fixture::new();
    let package = query_version(&fixture, 1);
    let held = Held::open(fixture);
    let mut refresh = Refresh::default();
    let wake = Wake::default();
    let valid = generation(H, false, &[package]);
    for invalid in ["id", "kind", "root", "name", "duplicate", "ambiguous"] {
        let mut read = valid.clone();
        match invalid {
            "id" => read["ready"][0]["generation_id"] = json!(""),
            "kind" => read["ready"][0]["closure"][0]["kind"] = Value::Null,
            "root" => read["ready"][0]["closure"][0]["root"] = Value::Null,
            "name" => read["ready"][0]["closure"][0]["name"] = json!("not/a/catalog/name"),
            "duplicate" => {
                let entry = read["ready"][0]["closure"][0].clone();
                read["ready"][0]["closure"]
                    .as_array_mut()
                    .unwrap()
                    .push(entry);
            }
            "ambiguous" => read["ready"].as_array_mut().unwrap().push(json!(false)),
            _ => unreachable!(),
        }
        publish(&held, read);
        step(&mut refresh, &held, &wake).unwrap();
        assert_eq!(
            differences(&held).selection,
            SelectionState::NoSelectionYet,
            "{invalid}"
        );
    }
    assert_eq!(count(&held, "catalog.read_blob"), 0);
    assert_no_ack(&held);
    publish(&held, generation(G, false, &[]));
    step(&mut refresh, &held, &wake).unwrap();
    assert_eq!(differences(&held).selection, SelectionState::Selected);
    let position = progress(&held);
    assert_eq!(position.committed_id.as_deref(), Some(G));
    assert_eq!(position.committed, position.acked);
    assert_no_ack(&held);
}

#[test]
fn malformed_neighbours_cannot_hide_a_valid_revoked_pin() {
    for bad_archive in [false, true] {
        let fixture = Fixture::new();
        let package = query_version(&fixture, 1);
        seed(&fixture, "copied", std::slice::from_ref(&package));
        let held = Held::open(fixture);
        let mut ready = on_wire(&package);
        ready["manifest_sha256"] = json!("invalid-manifest-digest");
        let mut read = revoked(&package);
        read["active"]["pinned_status"]
            .as_array_mut()
            .unwrap()
            .insert(0, json!(false));
        read["ready"] = json!([{"closure":[ready]}]);
        if bad_archive {
            read["ready"][0]["generation_id"] = json!(H);
        }
        publish(&held, read);
        let before = count(&held, "catalog.read_blob");
        step(&mut Refresh::default(), &held, &Wake::default()).unwrap();
        let changes = differences(&held);
        assert_eq!(changes.selection, SelectionState::NoSelectionYet);
        assert!(changes.entries[0].original.as_ref().unwrap().denied);
        assert_eq!(
            count(&held, "catalog.read_blob") - before,
            usize::from(bad_archive)
        );
        assert_no_ack(&held);
    }
}

fn revoked(package: &Value) -> Value {
    let mut read = generation(G, true, std::slice::from_ref(package));
    read["active"]["state"] = json!("degraded");
    read["active"]["error"] = json!({"code":"pinned_revoked"});
    read["active"]["pinned_status"] = json!([{
        "name": package["name"], "version": package["version"], "state":"revoked"
    }]);
    read
}

fn block_evidence_write(held: &Held) {
    sql(
        held,
        "CREATE TRIGGER reject_evidence BEFORE UPDATE OF value ON meta
                WHEN NEW.key='restore.catalog' BEGIN SELECT RAISE(ABORT, 'evidence blocked'); END",
    );
}

#[test]
fn unsaved_evidence_is_retried_without_reading_over_a_denial() {
    let fixture = Fixture::new();
    let package = query_version(&fixture, 1);
    let held = Held::open(fixture);
    let mut refresh = Refresh::default();
    let wake = Wake::default();
    let healthy = generation(G, true, std::slice::from_ref(&package));
    publish(&held, healthy.clone());
    step(&mut refresh, &held, &wake).unwrap();
    let identity = first_identity(&held);
    assert!(matches!(
        qualify(&held, &identity),
        Qualification::Qualified(_)
    ));

    block_evidence_write(&held);
    publish(&held, revoked(&package));
    let before = count(&held, "catalog.install_generation");
    let retry = step(&mut refresh, &held, &wake).unwrap_err();
    assert!(
        matches!(retry.failure.as_ref(), Failure::Store(error) if error.to_string().contains("evidence blocked"))
    );
    assert_eq!(
        qualify(&held, &identity),
        Qualification::NoConfirmedGeneration
    );
    assert!(
        !differences(&held).entries[0]
            .latest
            .as_ref()
            .unwrap()
            .denied
    );

    publish(&held, healthy);
    assert!(step(&mut refresh, &held, &wake).is_err());
    assert_eq!(count(&held, "catalog.install_generation"), before + 1);
    sql(&held, "DROP TRIGGER reject_evidence");
    step(&mut refresh, &held, &wake).unwrap();
    assert_eq!(count(&held, "catalog.install_generation"), before + 2);
    assert_eq!(qualify(&held, &identity), Qualification::Revoked);
    assert_no_ack(&held);
}

#[test]
fn status_push_during_evidence_backoff_does_not_install_the_stale_target() {
    let fixture = Fixture::new();
    let package = query_version(&fixture, 1);
    let stale = query_version(&fixture, 2);
    let fresh = fixture.version(SECOND, "1.0.0", manifest(1), SCRIPT);
    let held = Held::open(fixture);
    publish(&held, generation(G, true, std::slice::from_ref(&package)));
    step(&mut Refresh::default(), &held, &Wake::default()).unwrap();
    let identity = first_identity(&held);
    assert!(matches!(
        qualify(&held, &identity),
        Qualification::Qualified(_)
    ));

    let mut stale_read = revoked(&package);
    stale_read["ready"] = generation(H, false, &[stale])["ready"].clone();
    publish(&held, stale_read);
    block_evidence_write(&held);
    let before = lock(&held.transport.entorhinal.requests).len();
    let worker = worker(&held);
    wait_for(|| qualify(&held, &identity) == Qualification::NoConfirmedGeneration);

    let fresh_id = "generation:install:fresh";
    publish(
        &held,
        generation(fresh_id, true, std::slice::from_ref(&fresh)),
    );
    let wake = worker.wake();
    wake.push(true);
    // Leave the writer failing until the backoff has consumed the hint. The
    // worker must process the newer reply without another hint after recovery.
    wait_for(|| !lock(&wake.pending).wake);
    let changes = differences(&held);
    assert!(!changes.entries[0].latest.as_ref().unwrap().denied);
    sql(&held, "DROP TRIGGER reject_evidence");
    wait_for(|| progress(&held).committed_id.as_deref() != Some(G));
    drop(worker);

    assert_eq!(progress(&held).committed_id.as_deref(), Some(fresh_id));
    assert_eq!(qualify(&held, &identity), Qualification::Revoked);
    let requests = lock(&held.transport.entorhinal.requests);
    let requests = &requests[before..];
    assert_eq!(requests.len(), 3, "{requests:?}");
    assert_eq!(requests[0]["method"], "catalog.install_generation");
    assert_eq!(requests[1]["method"], "catalog.install_generation");
    assert_eq!(requests[2]["method"], "catalog.read_blob");
    assert_eq!(requests[2]["params"]["sha256"], fresh["archive_sha256"]);
}

#[test]
fn locks_are_preflighted_for_every_package_and_rechecked_at_the_same_id() {
    let fixture = Fixture::new();
    let first = query_version(&fixture, 1);
    let second = fixture.version(SECOND, "1.0.0", manifest(1), SCRIPT);
    let held = Held::open(fixture);
    let mut refresh = Refresh::default();
    let wake = Wake::default();
    let pending = generation(G, false, std::slice::from_ref(&first));
    let evidence = GenerationEvidence::decode(&pending);
    let rt = &held.module.rt;
    let store = rt.store();
    let position = store.held_catalog_progress().unwrap().unwrap();
    store.mark_held_catalog_evidence_unsaved();
    store
        .record_held_catalog_evidence(&position, &evidence, false)
        .unwrap();
    let root = fetch(&first, held.transport.as_ref());
    let prepared = rt
        .prepare_held_catalog_root(&position, root)
        .unwrap()
        .unwrap();
    assert!(matches!(
        rt.commit_held_catalog_generation(&position, G, &[prepared], &evidence)
            .unwrap(),
        HeldCommit::Applied { .. }
    ));
    let before = count(&held, "catalog.read_blob");
    let healthy = generation(H, true, &[first, second]);
    for (root, closure_inc, lock_inc) in [
        (true, json!(INCARNATION), json!("conflict")),
        (true, Value::Null, json!(INCARNATION)),
        (false, json!(INCARNATION), json!("conflict")),
        (false, Value::Null, Value::Null),
    ] {
        let mut read = healthy.clone();
        read["active"]["closure"][1]["root"] = json!(root);
        read["active"]["closure"][1]["incarnation"] = closure_inc;
        read["locked"][1]["incarnation"] = lock_inc;
        publish(&held, read);
        step(&mut refresh, &held, &wake).unwrap();
        assert_eq!(count(&held, "catalog.read_blob"), before);
        assert_eq!(progress(&held).committed_id.as_deref(), Some(G));
        assert_eq!(progress(&held).acked, 0);
    }
    publish(&held, healthy);
    step(&mut refresh, &held, &wake).unwrap();
    assert_eq!(count(&held, "catalog.read_blob"), before + 2);
    assert_eq!(progress(&held).committed_id.as_deref(), Some(H));
    assert_eq!(progress(&held).acked, progress(&held).committed);
    assert_eq!(
        differences(&held)
            .entries
            .iter()
            .filter(|e| e.confirmed.is_some())
            .count(),
        2
    );
    assert_no_ack(&held);
}

#[test]
fn a_marker_hint_rechecks_incarnation_for_the_same_running_worker() {
    let fixture = Fixture::new();
    let package = query_version(&fixture, 1);
    let held = Held::open(fixture);
    let healthy = generation(H, true, &[package]);
    let mut broken = healthy.clone();
    broken["locked"][0]["incarnation"] = json!("conflict");
    publish(&held, broken);
    let (entered, received) = std::sync::mpsc::channel();
    let (release, blocked) = std::sync::mpsc::channel();
    *lock(&held.transport.entorhinal.delayed_read) = Some((entered, blocked));
    let worker = worker(&held);
    // The transport has already captured the reply with the conflicting lock.
    received.recv_timeout(TIMEOUT).unwrap();
    publish(&held, healthy);
    worker.wake().marker();
    release.send(()).unwrap();
    wait_for(|| progress(&held).committed_id.as_deref() == Some(H));
    drop(worker);
    assert_eq!(count(&held, "catalog.install_generation"), 2);
    assert_eq!(count(&held, "catalog.read_blob"), 1);
    assert!(matches!(
        qualify(&held, &first_identity(&held)),
        Qualification::Qualified(_)
    ));
    assert_no_ack(&held);
}

#[test]
fn different_active_ids_commit_identical_rows_then_withdraw_the_last_flow() {
    let fixture = Fixture::new();
    let package = query_version(&fixture, 1);
    seed(&fixture, "copied", std::slice::from_ref(&package));
    let held = Held::open(fixture);
    let baseline = differences(&held).entries[0]
        .original
        .as_ref()
        .unwrap()
        .identity
        .clone();
    let mut refresh = Refresh::default();
    let wake = Wake::default();
    let preparation = progress(&held).committed;
    for (offset, id) in [G, H].into_iter().enumerate() {
        let mut read = generation(id, true, std::slice::from_ref(&package));
        if id == H {
            read["active"]["closure"]
                .as_array_mut()
                .unwrap()
                .push(json!({"kind":"module","name":"@example/another-module"}));
        }
        publish(&held, read);
        step(&mut refresh, &held, &wake).unwrap();
        let position = progress(&held);
        assert_eq!(position.committed, preparation + 1 + offset as i64);
        assert_eq!(position.committed, position.acked);
        assert_eq!(position.committed_id.as_deref(), Some(id));
        assert!(
            matches!(qualify(&held, &baseline), Qualification::Qualified(generation) if generation.id == id)
        );
        assert!(differences(&held).entries.is_empty());
    }

    let id = "generation:install:empty";
    publish(&held, generation(id, true, &[]));
    step(&mut refresh, &held, &wake).unwrap();
    let changes = differences(&held);
    assert_eq!(changes.selection, SelectionState::Selected);
    assert_eq!(changes.entries[0].absence, Some(Absence::Withdrawn));
    assert_eq!(progress(&held).committed_id.as_deref(), Some(id));
    assert_eq!(progress(&held).committed, progress(&held).acked);
    assert_no_ack(&held);
}

#[test]
fn same_id_with_a_missing_row_cannot_repair_or_confirm_itself() {
    let fixture = Fixture::new();
    let package = query_version(&fixture, 1);
    let held = Held::open(fixture);
    let mut refresh = Refresh::default();
    let wake = Wake::default();
    publish(&held, generation(G, true, &[package]));
    step(&mut refresh, &held, &wake).unwrap();
    let before = count(&held, "catalog.read_blob");
    let identity = first_identity(&held);
    assert!(matches!(
        qualify(&held, &identity),
        Qualification::Qualified(_)
    ));
    sql(
        &held,
        "DELETE FROM catalog_tool_policies; DELETE FROM catalog_installs",
    );
    step(&mut refresh, &held, &wake).unwrap();
    assert!(differences(&held).entries[0].confirmed.is_none());
    assert!(!matches!(
        qualify(&held, &identity),
        Qualification::Qualified(_)
    ));
    let confirmation: Value = held
        .module
        .rt
        .store()
        .read(|conn| {
            let text: String = conn.query_row(
                "SELECT value FROM meta WHERE key='restore.catalog'",
                [],
                |row| row.get(0),
            )?;
            Ok(serde_json::from_str::<Value>(&text).unwrap()["confirmation"].clone())
        })
        .unwrap();
    assert!(
        confirmation.is_null(),
        "the stale positive must be cleared durably"
    );
    assert_eq!(count(&held, "catalog.read_blob"), before);
    assert_no_ack(&held);
}

#[tokio::test]
async fn real_worker_saves_evidence_before_a_blocked_active_download() {
    let fixture = Fixture::new();
    echo_kind(&fixture.catalog, OpKind::Query);
    let installed = query_version(&fixture, 1);
    let candidate = query_version(&fixture, 2);
    let replacement = fixture.version(SECOND, "1.0.0", manifest(1), SCRIPT);
    let held = Held::open(fixture);
    publish(&held, generation(G, true, &[installed]));
    step(&mut Refresh::default(), &held, &Wake::default()).unwrap();
    let identity = first_identity(&held);
    let mut harness = held.harness().await;
    let route = bind(&mut harness, 1, catalog_target(), reserved(wire::MODULE)).await;
    let (_, body) = reply(&mut harness, route, CHECK, params(&candidate, false)).await;
    assert_eq!(asks(&body["result"], false), Some(&json!(false)));

    // Let the worker find out that the active id changed, then block only its
    // archive read. The release transaction and the Catalog check must still
    // finish before that download resumes.
    publish(&held, generation(H, true, &[replacement]));
    let (downloading, release) = held.block_blob();
    let worker = worker(&held);
    tokio::time::timeout(TIMEOUT, downloading)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(progress(&held).committed_id.as_deref(), Some(G));
    assert_eq!(
        qualify(&held, &identity),
        Qualification::NoConfirmedGeneration
    );
    let (kind, body) = reply(&mut harness, route, CHECK, params(&candidate, false)).await;
    assert_eq!(kind, FrameType::Response);
    assert_eq!(body["result"]["ok"], true);
    assert_eq!(asks(&body["result"], false), None);
    release.send(()).unwrap();
    tokio::time::timeout(TIMEOUT, async {
        while progress(&held).committed_id.as_deref() != Some(H) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    drop(worker);
    assert_eq!(count(&held, "catalog.install_generation"), 2);
    assert_no_ack(&held);
}

#[test]
fn ready_and_failed_reads_clear_confirmation_even_without_a_commit() {
    let fixture = Fixture::new();
    let package = query_version(&fixture, 1);
    let next = query_version(&fixture, 2);
    let held = Held::open(fixture);
    let mut refresh = Refresh::default();
    let wake = Wake::default();
    let healthy = generation(G, true, std::slice::from_ref(&package));
    publish(&held, healthy.clone());
    step(&mut refresh, &held, &wake).unwrap();
    let identity = first_identity(&held);
    for mode in [
        "read_failure",
        "bad_ready",
        "ambiguous",
        "transient",
        "committed_ready",
    ] {
        publish(&held, healthy.clone());
        step(&mut refresh, &held, &wake).unwrap();
        assert!(matches!(
            qualify(&held, &identity),
            Qualification::Qualified(_)
        ));
        let mut read = healthy.clone();
        read["ready"] = generation(H, false, std::slice::from_ref(&next))["ready"].clone();
        match mode {
            "read_failure" => held
                .transport
                .entorhinal
                .generation_failures
                .store(1, Ordering::Release),
            "bad_ready" => read["ready"][0]["closure"][0]["kind"] = Value::Null,
            "ambiguous" => read["ready"].as_array_mut().unwrap().push(json!(false)),
            "transient" => held
                .transport
                .entorhinal
                .blob_failures
                .store(1, Ordering::Release),
            "committed_ready" => {}
            _ => unreachable!(),
        }
        // A content refusal is sticky for its own target id, not a later target.
        if mode == "bad_ready" {
            read["ready"][0]["generation_id"] = json!("generation:install:bad");
        }
        publish(&held, read);
        let result = step(&mut refresh, &held, &wake);
        assert_eq!(
            result.is_err(),
            matches!(mode, "read_failure" | "transient"),
            "{mode}"
        );
        if mode == "committed_ready" {
            assert_eq!(progress(&held).committed_id.as_deref(), Some(H));
            assert!(
                differences(&held)
                    .entries
                    .iter()
                    .all(|e| e.confirmed.is_none())
            );
        } else {
            assert_eq!(progress(&held).committed_id.as_deref(), Some(G));
            assert_eq!(
                qualify(&held, &identity),
                Qualification::NoConfirmedGeneration,
                "{mode}"
            );
            assert_no_ack(&held);
        }
    }
}

fn wait_for(mut condition: impl FnMut() -> bool) {
    let until = Instant::now() + TIMEOUT;
    while !condition() {
        assert!(
            Instant::now() < until,
            "held Catalog worker did not make progress"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn copied_package_waits_for_its_module_under_worker_backoff() {
    let fixture = Fixture::new();
    let package = query_version(&fixture, 1);
    seed(&fixture, "copied", std::slice::from_ref(&package));
    let catalog = fixture.catalog.clone();
    turn_off(&fixture, "mock");
    let held = Held::open(fixture);
    publish(&held, generation(G, true, &[package]));
    let started = Instant::now();
    let worker = worker(&held);
    wait_for(|| count(&held, "catalog.install_generation") >= 2);
    assert!(started.elapsed() >= Duration::from_millis(250));
    assert_eq!(differences(&held).selection, SelectionState::NoSelectionYet);
    lock(&catalog.unreachable).remove("mock");
    lock(&held.transport.entorhinal.modules_off).remove("mock");
    wait_for(|| progress(&held).committed_id.as_deref() == Some(G));
    drop(worker);
    assert_eq!(progress(&held).committed, progress(&held).acked);
    assert_no_ack(&held);
}

#[test]
fn copied_package_that_fails_intake_refuses_its_target_id() {
    let fixture = Fixture::new();
    let package = query_version(&fixture, 1);
    seed(&fixture, "copied", &[package]);
    let mut manifest = manifest(1);
    manifest["ends"] = json!("unsupported");
    let older = fixture.version(NAME, "1.0.0", manifest, SCRIPT);
    let root = fetch(&older, fixture.entorhinal.as_ref());
    fixture.module.rt.store().write(|tx| {
        tx.execute("UPDATE catalog_installs SET manifest=?1,code_hash=?2,archive_sha256=?3 WHERE package=?4",
            rusqlite::params![root.manifest, basal_core::ids::code_hash(&root.script, &root.manifest), root.archive_sha256, root.package])?;
        Ok(())
    }).unwrap();
    let held = Held::open(fixture);
    publish(&held, generation(G, false, &[older]));
    let before = count(&held, "catalog.read_blob");
    let mut refresh = Refresh::default();
    let wake = Wake::default();
    step(&mut refresh, &held, &wake).unwrap();
    assert_eq!(count(&held, "catalog.read_blob"), before + 1);
    assert!(
        matches!(&lock(&held.module.catalog_findings).bad_generation, Some((finding, Some(id)))
        if id == G && matches!(&finding.kind, FindingKind::BadGeneration { field, .. } if field == "manifest"))
    );
    step(&mut refresh, &held, &wake).unwrap();
    assert_eq!(
        count(&held, "catalog.read_blob"),
        before + 1,
        "content refusal is sticky"
    );
    assert_eq!(differences(&held).selection, SelectionState::NoSelectionYet);
    assert_no_ack(&held);
}

#[test]
fn held_logs_report_counts_and_bounded_codes() {
    let fixture = Fixture::new();
    let package = query_version(&fixture, 1);
    seed(&fixture, "copied", &[package]);
    let held = Held::open(fixture);
    let wake = Wake {
        clock: Clock::manual(1),
        hold_until_ms: Some(2),
        ..Wake::default()
    };
    let mut refresh = Refresh::default();
    let logs = basal_host::test_support::logs::CapturedLogs::new();
    publish(&held, generation(G, true, &[]));
    step(&mut refresh, &held, &wake).unwrap();
    assert_eq!(
        differences(&held).entries[0].absence,
        Some(Absence::Unconfirmed)
    );
    assert_eq!(lock(&wake.pending).reconcile_at_ms, Some(2));
    wake.clock.set(2);
    assert!(wake.wait());
    step(&mut refresh, &held, &wake).unwrap();
    assert_eq!(
        differences(&held).entries[0].absence,
        Some(Absence::Withdrawn)
    );

    let private = "/private/synthetic/restored-catalog";
    let remote_code = "synthetic-private-diagnostic";
    let retry = Retry::new(
        Some(private),
        WireError::Refused {
            code: remote_code.into(),
            message: format!("could not open {NAME} in {private}"),
        },
    );
    RetryWarnings::default().log_held_retry(&retry, Duration::from_millis(250), Instant::now());
    let events = lock(&logs.0);
    assert!(events.iter().any(|(_, fields)| fields.contains("count=1")
        && fields.contains("holding startup catalog omissions")));
    assert!(
        events
            .iter()
            .any(|(_, fields)| fields.contains("code=\"catalog_refused\""))
    );
    for (_, fields) in events.iter() {
        assert!(
            ![NAME, ID, private, remote_code]
                .iter()
                .any(|value| fields.contains(value)),
            "{fields}"
        );
    }
}
