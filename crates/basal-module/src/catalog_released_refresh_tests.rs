use super::refresh_cases::generation;
use super::*;

const RUN: &str = "serial-reader-release";
const G1: &str = "generation:install:one";
const G2: &str = "generation:install:two";
const A: &str = "@example/a";
const B: &str = "@example/b";
const X: &str = "@example/x";
const READ: &str = "catalog.install_generation";
const BLOB: &str = "catalog.read_blob";
const ACK: &str = "catalog.ack_activation";

fn package(f: &Fixture, name: &str, version: u32) -> Value {
    let mut definition = manifest(version);
    definition["id"] = json!(wire::map_name(name).unwrap());
    f.version(name, &format!("{version}.0.0"), definition, SCRIPT)
}

fn publish(f: &Released, reply: Value) {
    *lock(&f.entorhinal.generation) = reply;
}

fn attach_ready(mut active: Value, ready: Value) -> Value {
    active["ready"] = ready["ready"].clone();
    let locks = active["locked"].as_array_mut().unwrap();
    for lock in ready["locked"].as_array().unwrap() {
        if !locks.contains(lock) {
            locks.push(lock.clone());
        }
    }
    active
}

struct Released {
    module: Module,
    catalog: Arc<CheckedCatalog>,
    transport: Arc<ReviewTransport>,
    entorhinal: Arc<Entorhinal>,
    _dir: TestDir,
}

impl Released {
    fn open(catalog: Arc<CheckedCatalog>, transport: Arc<ReviewTransport>) -> Module {
        Fixture::open_configured(
            &transport.entorhinal.db,
            catalog,
            transport.clone(),
            Arc::new(CoreConsent::new(transport.clone())),
            Arc::new(MockHost::new()),
            false,
            (Fixture::config(), Arc::new(NoHooks)),
        )
    }

    fn restart(self) -> Self {
        drop(self.module);
        let module = Self::open(self.catalog.clone(), self.transport.clone());
        Self { module, ..self }
    }

    fn count(&self, method: &str) -> usize {
        lock(&self.entorhinal.requests)
            .iter()
            .filter(|request| request["method"] == method)
            .count()
    }

    fn apply(&self) -> Result<(), Retry> {
        step(
            self,
            &mut released_refresh::Refresh::default(),
            &Wake::default(),
        )
    }
}

fn release(fixture: Fixture) -> Released {
    let (catalog, transport, dir) = Held::stop_fixture(fixture);
    let entorhinal = transport.entorhinal.clone();
    std::fs::remove_dir_all(dir.0.join("run-log")).unwrap();
    prepare_restore(&entorhinal.db, RUN, FIXTURE_START_MS);
    let held = Held::serving_module(catalog.clone(), transport.clone());
    assert!(matches!(
        restore_at_rest::finish(
            held.rt.store(),
            RUN,
            restore_at_rest::FinishDecision::NoReview
        )
        .unwrap(),
        restore_at_rest::FinishOutcome::Recorded { receipt: None }
    ));
    drop(held);
    let module = Released::open(catalog.clone(), transport.clone());
    Released {
        module,
        catalog,
        transport,
        entorhinal,
        _dir: dir,
    }
}

fn flags(f: &Released, name: &str) -> Vec<(u32, bool, bool)> {
    f.module.rt.store().read(|conn| {
        let mut stmt = conn.prepare("SELECT version, installed, awaiting_local_check FROM catalog_installs WHERE package=?1 ORDER BY version")?;
        Ok(stmt.query_map([wire::map_name(name).unwrap()], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?.collect::<rusqlite::Result<_>>()?)
    }).unwrap()
}

fn sql(module: &Module, statement: &str) {
    module
        .rt
        .store()
        .write(|tx| Ok(tx.execute_batch(statement)?))
        .unwrap();
}

fn step(f: &Released, reader: &mut released_refresh::Refresh, wake: &Wake) -> Result<(), Retry> {
    refresh_serial(
        &f.module.rt,
        f.transport.as_ref(),
        &f.module.catalog_findings,
        wake,
        reader,
        || f.module.wake_catalog_filer(),
    )
}

fn progress(f: &Released) -> Progress {
    f.module.rt.catalog_progress().unwrap()
}

fn change_blob(f: &Released, entry: &Value, bytes: Vec<u8>) -> Vec<u8> {
    lock(&f.entorhinal.blobs)
        .insert(entry["archive_sha256"].as_str().unwrap().into(), bytes)
        .unwrap()
}

#[test]
fn released_reader_confirms_matching_bytes_with_no_commit_or_ack() {
    for empty_committed_id in [false, true] {
        let f = Fixture::new();
        let a = package(&f, A, 1);
        seed(&f, G1, std::slice::from_ref(&a));
        if empty_committed_id {
            sql(&f.module, "UPDATE catalog_generation SET committed_id=NULL");
        }
        let f = release(f);
        assert_eq!(flags(&f, A), [(1, true, true)]);
        let baseline = progress(&f);
        publish(&f, generation(G1, true, &[a]));
        let before = f.count(BLOB);
        f.apply().unwrap();
        assert_eq!(flags(&f, A), [(1, true, false)]);
        assert_eq!(progress(&f), baseline);
        assert_eq!(f.count(BLOB), before + 1);
        assert_eq!(f.count(ACK), 0);
        let writes = f.module.rt.store().write_transactions_for_test();
        f.apply().unwrap();
        assert_eq!(f.module.rt.store().write_transactions_for_test(), writes);
        assert_eq!(f.count(BLOB), before + 1);
    }
}

#[test]
fn released_reader_confirms_siblings_before_ready_and_retries_transient_siblings() {
    for fail_blob in [false, true] {
        let f = Fixture::new();
        let a1 = package(&f, A, 1);
        let a2 = package(&f, A, 2);
        let b1 = package(&f, B, 1);
        seed(&f, G1, &[a1.clone(), b1.clone()]);
        let f = release(f);
        let active = generation(G1, true, &[a1, b1.clone()]);
        publish(&f, attach_ready(active, generation(G2, false, &[a2, b1])));
        if fail_blob {
            f.entorhinal.blob_failures.store(1, Ordering::Release);
        }
        let result = f.apply();
        assert_eq!(result.is_err(), fail_blob);
        assert_eq!(flags(&f, A), [(1, false, true), (2, true, true)]);
        assert_eq!(flags(&f, B), [(1, true, fail_blob)]);
        assert_eq!(progress(&f).committed_id.as_deref(), Some(G2));
        assert_eq!(f.count(ACK), 1);
        f.apply().unwrap();
        assert_eq!(flags(&f, A), [(1, false, true), (2, true, true)]);
        assert_eq!(flags(&f, B), [(1, true, false)]);
        assert_eq!(f.count(ACK), 1);
    }
}

#[test]
fn released_reader_unavailable_archive_blocks_only_a_ready_target_that_requires_it() {
    struct UnavailableArchive<'a> {
        peer: &'a Entorhinal,
        digest: &'a str,
        attempts: AtomicUsize,
    }

    impl Transport for UnavailableArchive<'_> {
        fn catalog(&self) -> Result<Value, WireError> {
            self.peer.catalog()
        }

        fn management(
            &self,
            module: &str,
            method: &str,
            params: Value,
        ) -> Result<Value, WireError> {
            if method == BLOB && params["sha256"] == self.digest {
                self.attempts.fetch_add(1, Ordering::Relaxed);
                return Err(WireError::TimedOut("this archive is unavailable".into()));
            }
            self.peer.management(module, method, params)
        }

        fn tool(&self, module: &str, op: &str, args: Value, key: &str) -> Result<Value, WireError> {
            self.peer.tool(module, op, args, key)
        }
    }

    for ready_needs_b in [false, true] {
        let f = Fixture::new();
        let a1 = package(&f, A, 1);
        let a2 = package(&f, A, 2);
        let b1 = package(&f, B, 1);
        seed(&f, G1, &[a1.clone(), b1.clone()]);
        let f = release(f);
        let mut target = vec![a2];
        if ready_needs_b {
            target.push(b1.clone());
        }
        publish(
            &f,
            attach_ready(
                generation(G1, true, &[a1, b1.clone()]),
                generation(G2, false, &target),
            ),
        );
        let transport = UnavailableArchive {
            peer: &f.entorhinal,
            digest: b1["archive_sha256"].as_str().unwrap(),
            attempts: AtomicUsize::new(0),
        };
        let baseline = progress(&f);
        let retry = refresh_serial(
            &f.module.rt,
            &transport,
            &f.module.catalog_findings,
            &Wake::default(),
            &mut released_refresh::Refresh::default(),
            || f.module.wake_catalog_filer(),
        )
        .unwrap_err();
        assert!(matches!(retry.failure.as_ref(), Failure::Read(_)));
        assert_eq!(
            transport.attempts.load(Ordering::Relaxed),
            1 + usize::from(ready_needs_b)
        );
        assert_eq!(flags(&f, B), [(1, true, true)]);
        if ready_needs_b {
            assert_eq!(flags(&f, A), [(1, true, true)]);
            assert_eq!(progress(&f), baseline);
            assert_eq!(f.count(ACK), 0);
        } else {
            assert_eq!(flags(&f, A), [(1, false, true), (2, true, true)]);
            assert_eq!(progress(&f).committed, baseline.committed + 1);
            assert_eq!(f.count(ACK), 1);
        }
    }
}

#[test]
fn released_reader_reports_bad_archives_by_package_and_clears_the_rest() {
    let f = Fixture::new();
    let named = [A, B, X, "@example/y", "@example/z"];
    let entries: Vec<_> = named.into_iter().map(|name| package(&f, name, 1)).collect();
    seed(&f, G1, &entries);
    let f = release(f);
    let good = change_blob(&f, &entries[2], b"bad bytes".to_vec());
    publish(&f, generation(G1, true, &entries));
    f.apply().unwrap();
    for name in named {
        assert_eq!(flags(&f, name), [(1, true, name == X)]);
    }
    {
        let health = lock(&f.module.catalog_findings);
        assert!(health.bad_generation.is_none());
        assert!(matches!(&health.package_content["example--x"].finding.kind,
            FindingKind::BadGeneration { package: Some(name), .. } if name == X));
    }
    change_blob(&f, &entries[2], good);
    f.apply().unwrap();
    assert_eq!(flags(&f, X), [(1, true, false)]);
    assert!(lock(&f.module.catalog_findings).package_content.is_empty());
    assert_eq!(f.count(ACK), 0);
}

#[test]
fn released_reader_adopts_new_incarnation_or_history_then_reads_once_more() {
    for history in [false, true] {
        let f = Fixture::new();
        let a1 = package(&f, A, 1);
        seed(&f, G1, std::slice::from_ref(&a1));
        if history {
            let a2 = package(&f, A, 2);
            seed(&f, G2, &[a2]);
        }
        let f = release(f);
        let baseline = progress(&f);
        let mut reply = generation(if history { G1 } else { G2 }, true, &[a1]);
        if !history {
            reply["active"]["closure"][0]["incarnation"] = json!("new-incarnation");
            reply["locked"][0]["incarnation"] = json!("new-incarnation");
        }
        publish(&f, reply);
        let before = f.count(READ);
        f.apply().unwrap();
        assert_eq!(f.count(READ), before + 2);
        assert_eq!(progress(&f).committed, baseline.committed + 1);
        assert_eq!(flags(&f, A)[0], (1, true, false));
        assert_eq!(f.count(ACK), 0);
        assert_eq!(
            f.module
                .rt
                .store()
                .read(|conn| {
                    Ok(conn.query_row(
            "SELECT incarnation FROM catalog_installs WHERE package='example--a' AND installed=1",
            [], |row| row.get::<_, String>(0),
        )?)
                })
                .unwrap(),
            if history {
                INCARNATION
            } else {
                "new-incarnation"
            }
        );
    }
}

#[test]
fn released_reader_does_not_roll_back_checked_packages_for_waiting_active_pins() {
    let f = Fixture::new();
    let a1 = package(&f, A, 1);
    let b1 = package(&f, B, 1);
    let a2 = package(&f, A, 2);
    let b2 = package(&f, B, 2);
    seed(&f, G1, &[a1.clone(), b1.clone()]);
    let f = release(f);
    let active = generation(G1, true, &[a1, b1]);
    let mut withheld = active.clone();
    withheld["active"]["pinned_status"] =
        json!([{"name":A,"version":"1.0.0","state":"unavailable"}]);
    publish(&f, withheld);
    f.apply().unwrap();
    assert_eq!(flags(&f, A), [(1, true, true)]);
    assert_eq!(flags(&f, B), [(1, true, false)]);
    publish(
        &f,
        attach_ready(active.clone(), generation(G2, false, &[a2, b2])),
    );
    f.apply().unwrap();
    let baseline = progress(&f);
    publish(&f, active);
    f.apply().unwrap();
    assert_eq!(progress(&f), baseline);
    assert_eq!(flags(&f, A), [(1, false, true), (2, true, true)]);
    assert_eq!(flags(&f, B), [(1, false, false), (2, true, false)]);
    assert_eq!(f.count(ACK), 1);
}

#[test]
fn released_reader_adoption_errors_do_not_undo_confirmations_or_refuse_the_active_id() {
    for permanent in [false, true] {
        let f = Fixture::new();
        let b = package(&f, B, 1);
        let x = package(&f, X, 1);
        seed(&f, G1, std::slice::from_ref(&b));
        let f = release(f);
        let good = change_blob(&f, &x, b"bad bytes".to_vec());
        publish(&f, generation(G2, true, &[b, x.clone()]));
        let baseline = progress(&f);
        f.apply().unwrap();
        assert_eq!(flags(&f, B), [(1, true, false)]);
        assert_eq!(progress(&f), baseline);
        assert!(flags(&f, X).is_empty());
        {
            let health = lock(&f.module.catalog_findings);
            assert!(health.bad_generation.is_none());
            assert!(health.package_content.contains_key("example--x"));
        }
        if !permanent {
            change_blob(&f, &x, good);
        }
        f.apply().unwrap();
        let health = lock(&f.module.catalog_findings);
        if permanent {
            assert_eq!(
                health.bad_generation.as_ref().unwrap().1.as_deref(),
                Some(G2)
            );
            assert_eq!(progress(&f), baseline);
        } else {
            assert!(health.package_content.is_empty());
            assert_eq!(flags(&f, X), [(1, true, false)]);
            assert_eq!(progress(&f).committed, baseline.committed + 1);
        }
        assert_eq!(f.count(ACK), 0);
    }
}

#[test]
fn released_reader_unavailable_absent_package_retries_after_confirming_its_sibling() {
    let f = Fixture::new();
    let b = package(&f, B, 1);
    let x = package(&f, X, 1);
    seed(&f, G1, std::slice::from_ref(&b));
    let f = release(f);
    publish(&f, generation(G2, true, &[x, b]));
    let baseline = progress(&f);
    let mut before_first_blob = true;
    let peer = f.entorhinal.clone();
    *lock(&f.transport.observe_request) = Some(Box::new(move |method| {
        if method == BLOB && std::mem::take(&mut before_first_blob) {
            // B's confirmation archive was fetched. Fail X, the first
            // archive requested by the subsequent all-or-nothing adoption.
            peer.blob_failures.store(1, Ordering::Release);
        }
    }));
    assert!(matches!(
        f.apply().unwrap_err().failure.as_ref(),
        Failure::Read(_)
    ));
    assert_eq!(flags(&f, B), [(1, true, false)]);
    assert!(flags(&f, X).is_empty());
    assert_eq!(progress(&f), baseline);
    assert_eq!(f.count(ACK), 0);
}

#[test]
fn released_reader_refused_ready_id_stays_refused_after_activation() {
    let f = Fixture::new();
    let b = package(&f, B, 1);
    let x = package(&f, X, 1);
    seed(&f, G1, std::slice::from_ref(&b));
    let f = release(f);
    let good = change_blob(&f, &x, b"bad bytes".to_vec());
    publish(&f, generation(G2, false, std::slice::from_ref(&x)));
    f.apply().unwrap();
    assert_eq!(
        lock(&f.module.catalog_findings)
            .bad_generation
            .as_ref()
            .unwrap()
            .1
            .as_deref(),
        Some(G2)
    );
    change_blob(&f, &x, good);
    let baseline = progress(&f);
    publish(&f, generation(G2, true, &[b, x]));
    f.apply().unwrap();
    assert_eq!(flags(&f, B), [(1, true, false)]);
    assert!(flags(&f, X).is_empty());
    assert_eq!(progress(&f), baseline);
    assert_eq!(
        lock(&f.module.catalog_findings)
            .bad_generation
            .as_ref()
            .unwrap()
            .1
            .as_deref(),
        Some(G2)
    );
    assert_eq!(f.count(ACK), 0);
}

#[test]
fn released_reader_waiting_omissions_require_complete_evidence_and_startup_window() {
    let f = Fixture::new();
    let a = package(&f, A, 1);
    seed(&f, G1, std::slice::from_ref(&a));
    let f = release(f);
    let valid = generation(G2, true, &[]);
    let mut reader = released_refresh::Refresh::default();
    let wake = Wake {
        hold_until_ms: Some(FIXTURE_START_MS + 1),
        ..Wake::default()
    };
    publish(&f, valid.clone());
    step(&f, &mut reader, &wake).unwrap();
    assert_eq!(flags(&f, A), [(1, true, true)]);
    f.module.rt.config().clock.set(FIXTURE_START_MS + 1);
    for field in ["lock", "consumers", "ready", "still_locked", "two_ready"] {
        let mut reply = valid.clone();
        match field {
            "lock" => reply["locked"] = json!([false]),
            "consumers" => reply["active"]["consumers"] = json!([false]),
            "ready" => reply["ready"] = json!([{"generation_id":"bad","closure":false}]),
            "still_locked" => reply["locked"] = json!([{"name":A,"incarnation":INCARNATION}]),
            "two_ready" => {
                reply["ready"] = json!([
                    {"generation_id":"one","closure":[]}, {"generation_id":"two","closure":[]}
                ])
            }
            _ => unreachable!(),
        }
        publish(&f, reply);
        let _ = step(&f, &mut reader, &wake);
        assert_eq!(flags(&f, A), [(1, true, true)], "{field}");
    }
    publish(&f, valid);
    step(&f, &mut reader, &wake).unwrap();
    assert_eq!(flags(&f, A), [(1, false, true)]);
    assert_eq!(f.count(ACK), 0);
}

#[test]
fn released_reader_retries_retained_exact_denial_before_next_lookup() {
    let f = Fixture::new();
    let a = package(&f, A, 1);
    let b = package(&f, B, 1);
    seed(&f, G1, std::slice::from_ref(&b));
    let f = release(f);
    let mut reply = generation(G1, true, &[a.clone(), b.clone()]);
    reply["active"]["state"] = json!("degraded");
    reply["active"]["error"] = json!({"code":"pinned_revoked"});
    reply["active"]["pinned_status"] = json!([{"name":A,"version":"1.0.0","state":"revoked"}]);
    reply["active"]["consumers"] = json!(false);
    reply["ready"] = json!(false);
    reply["locked"] = json!(false);
    publish(&f, reply);
    sql(
        &f.module,
        "CREATE TRIGGER reject_denial BEFORE UPDATE OF value ON meta WHEN NEW.key='restore.catalog' BEGIN SELECT RAISE(ABORT, 'denial blocked'); END",
    );
    let mut reader = released_refresh::Refresh::default();
    let wake = Wake::default();
    assert!(matches!(
        step(&f, &mut reader, &wake).unwrap_err().failure.as_ref(),
        Failure::Store(_)
    ));
    let reads = f.count(READ);
    assert!(step(&f, &mut reader, &wake).is_err());
    assert_eq!(f.count(READ), reads);
    sql(&f.module, "DROP TRIGGER reject_denial");
    publish(
        &f,
        attach_ready(
            generation(G1, true, std::slice::from_ref(&b)),
            generation(G2, false, &[a, b]),
        ),
    );
    step(&f, &mut reader, &wake).unwrap();
    assert_eq!(flags(&f, B), [(1, true, false)]);
    assert_eq!(f.count(ACK), 1);
    let f = f.restart();
    assert!(f.module.rt.store().read(|conn| Ok(conn.query_row(
        "SELECT revoked_at IS NOT NULL FROM catalog_installs WHERE package='example--a' AND installed=1",
        [], |row| row.get::<_, bool>(0),
    )?)).unwrap());
}

#[test]
fn released_reader_saves_exact_denials_but_not_stale_confirmations_after_local_commit() {
    let f = Fixture::new();
    let a = package(&f, A, 1);
    let b = package(&f, B, 1);
    let x = package(&f, X, 1);
    seed(&f, G1, std::slice::from_ref(&b));
    let f = release(f);
    let rt = &f.module.rt;
    let prepared = rt
        .prepare_catalog_root(fetch(&x, f.transport.as_ref()))
        .unwrap();
    let mut reply = generation(G1, true, &[a.clone(), b]);
    reply["active"]["state"] = json!("degraded");
    reply["active"]["error"] = json!({"code":"pinned_revoked"});
    reply["active"]["pinned_status"] = json!([{"name":A,"version":"1.0.0","state":"revoked"}]);
    publish(&f, reply);
    let (entered, entry) = std::sync::mpsc::channel();
    let (release_read, wait) = std::sync::mpsc::channel();
    *lock(&f.entorhinal.delayed_read) = Some((entered, wait));
    let baseline = progress(&f);
    let before = f.count(BLOB);
    std::thread::scope(|s| {
        let delayed = s.spawn(|| f.apply().unwrap());
        entry.recv_timeout(TIMEOUT).unwrap();
        assert!(matches!(
            rt.commit_active_catalog_generation(baseline.committed, G2, &[prepared], &[])
                .unwrap(),
            Commit::Applied { .. }
        ));
        publish(
            &f,
            json!({"generation":12,"active":null,"ready":[],"locked":[]}),
        );
        release_read.send(()).unwrap();
        delayed.join().unwrap();
    });
    assert_eq!(flags(&f, B), [(1, true, true)]);
    assert_eq!(f.count(BLOB), before);
    assert_eq!(f.count(ACK), 0);
    let prepared = rt
        .prepare_catalog_root(fetch(&a, f.transport.as_ref()))
        .unwrap();
    assert!(matches!(
        rt.commit_active_catalog_generation(
            baseline.committed + 1,
            "after-denial",
            &[prepared],
            &[]
        )
        .unwrap(),
        Commit::Applied { .. }
    ));
    assert!(rt.store().read(|conn| Ok(conn.query_row(
        "SELECT revoked_at IS NOT NULL FROM catalog_installs WHERE package='example--a' AND installed=1",
        [], |row| row.get::<_, bool>(0),
    )?)).unwrap());
}
