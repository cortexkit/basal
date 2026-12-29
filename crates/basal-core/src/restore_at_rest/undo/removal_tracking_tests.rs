use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use basal_host::transport::WireError;
use basal_host::{
    CallClass, CallRequest, CompletionSink, Dispatched, Host, MockCatalog, TransportError,
};
use basal_proto::CallKind;
use rusqlite::{Transaction, params};
use serde_json::{Value, json};

use crate::clock::Clock;
use crate::restore_at_rest::interrupted::tests::Fixture;
use crate::restore_at_rest::programs_tests::open;
use crate::restore_at_rest::{FinishDecision, FinishOutcome, Inputs, finish, prepare};
use crate::{Config, Result, Runtime, Store, cards, install, secret_revocation};

const INPUTS: Inputs<'static> = Inputs {
    run_id: "track-removals",
    this_computer: true,
    restored_at_ms: 10_000,
    read_at_ms: 11_000,
};
const NOW: i64 = 20_000;

type VaultReply = std::result::Result<Value, WireError>;
type DuringSend = Box<dyn FnOnce() + Send>;

#[derive(Default)]
struct Vault {
    expected: Mutex<VecDeque<(Value, VaultReply)>>,
    during_send: Mutex<Option<DuringSend>>,
}

impl Vault {
    fn expect(&self, request: Value, reply: VaultReply) {
        self.expected.lock().unwrap().push_back((request, reply));
    }

    fn assert_done(&self) {
        assert!(
            self.expected.lock().unwrap().is_empty(),
            "missing vault calls"
        );
    }
}

impl Host for Vault {
    fn classify(&self, _: &CallKind) -> CallClass {
        panic!("unexpected classify")
    }
    fn dispatch(&self, _: &CallRequest) -> std::result::Result<Dispatched, TransportError> {
        panic!("unexpected dispatch")
    }
    fn now_ms(&self) -> f64 {
        panic!("unexpected host clock")
    }
    fn random(&self) -> f64 {
        panic!("unexpected host random")
    }
    fn attach(&self, _: Arc<dyn CompletionSink>) {
        panic!("unexpected attachment")
    }
    fn secret_revoke(&self, request: Value) -> VaultReply {
        let (expected, reply) = self
            .expected
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected vault call");
        assert_eq!(request, expected);
        if let Some(callback) = self.during_send.lock().unwrap().take() {
            callback();
        }
        reply
    }
}

impl crate::channel::WorkerSource for Vault {
    fn worker(
        &self,
    ) -> std::result::Result<Box<dyn crate::channel::WorkerChannel>, crate::channel::ChannelError>
    {
        panic!("unexpected worker")
    }
}

fn runtime(store: Arc<Store>, vault: Arc<Vault>, clock: Clock) -> Runtime {
    Runtime::for_restore_probe(
        store,
        None,
        vault.clone(),
        Arc::new(MockCatalog::standard()),
        vault,
        Config {
            clock,
            ..Config::default()
        },
    )
    .unwrap()
}

fn release(f: &mut Fixture) -> Store {
    prepare(f.store(), INPUTS).unwrap();
    drop(f.take_reopened());
    finish_and_reopen(f, INPUTS.run_id)
}

fn finish_and_reopen(f: &Fixture, run_id: &str) -> Store {
    let held = open(f.root()).unwrap();
    held.set_clock(Clock::manual(INPUTS.read_at_ms));
    assert!(matches!(
        finish(&held, run_id, FinishDecision::NoReview).unwrap(),
        FinishOutcome::Recorded { .. }
    ));
    drop(held);
    open(f.root()).unwrap()
}

fn approved(tx: &Transaction<'_>, flow: &str, version: u32, id: &str) -> Result<()> {
    tx.execute(
        "INSERT INTO flows(flow_id,created_at,owner) VALUES(?1,0,'agent-a') ON CONFLICT DO NOTHING",
        [flow],
    )?;
    let manifest = json!({"id":flow,"version":version,"purpose":"Test grant cleanup",
        "explanation":"Exercises removal of a version's secret grants without contacting the vault.",
        "trigger":{"schedule":{"interval":"1h"}},
        "net":{"fetch":[{"host":"x.test","methods":["GET"]}]},
        "secrets":[{"name":"key","target":{"scheme":"https","host":"x.test","path":"/"},"methods":["GET"]}]});
    assert!(crate::manifest::Manifest::parse(&manifest.to_string()).is_ok());
    tx.execute(
        "INSERT INTO installs (flow_id,version,code_hash,manifest,script,author,state,installed_at,
          approval_ref,approved_at,approval_kind,install_id)
         VALUES (?1,?2,zeroblob(32),?3,'return 1','agent-a','approved',1,'approved',1,'card',?4)",
        params![flow, version, manifest.to_string(), id],
    )?;
    tx.execute(
        "INSERT INTO install_cards(flow_id,version,card_id,code_hash,author,card,state,created_at,
                                   attempt,install_id,decided_by,decided_at)
         VALUES (?1,?2,?3,zeroblob(32),'agent-a','{}','approved',1,1,?4,'operator',1)",
        params![flow, version, format!("{flow}-{version}"), id],
    )?;
    tx.execute(
        "UPDATE flows SET approved_version=?2 WHERE flow_id=?1",
        params![flow, version],
    )?;
    Ok(())
}

type Record = (Option<i64>, String, String, Option<u32>, bool, String);

fn records(store: &Store) -> Vec<Record> {
    store.read(|conn| {
        let records = conn.prepare(
            "SELECT seq,install_id,scope,scope_version,catalog,disposition FROM undo_removals ORDER BY seq",
        )?.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        assert_eq!(conn.query_row("SELECT record_count FROM undo_tracking", [], |r| r.get::<_, i64>(0))?, i64::try_from(records.len()).unwrap());
        Ok(records)
    }).unwrap()
}

fn cleanup(store: &Store) -> (String, i64) {
    store
        .write(|tx| {
            let id = cards::mint_install_id(tx)?;
            secret_revocation::enqueue_catalog_attempt(tx, "catalog", &id, 1, NOW, false)?;
            let seq = tx.query_row(
                "SELECT seq FROM undo_removals WHERE install_id=?1",
                [&id],
                |r| r.get(0),
            )?;
            Ok((id, seq))
        })
        .unwrap()
}

#[test]
fn removal_tracking_exact_requests_retries_and_retention() {
    let mut f = Fixture::new("tracking-requests");
    secret_revocation_fixture_donor(f.store());
    let store = release(&mut f);
    let (ordinary, catalog) = store
        .write(|tx| {
            let ordinary = cards::mint_install_id(tx)?;
            approved(tx, "keys", 1, &ordinary)?;
            assert!(install::revoke(tx, "keys", 1, "test removal", NOW)?);
            assert!(!install::revoke(tx, "keys", 1, "test repeat", NOW)?);
            let successor = cards::mint_install_id(tx)?;
            approved(tx, "keys", 2, &successor)?;
            let catalog = cards::mint_install_id(tx)?;
            secret_revocation::enqueue_catalog_attempt(tx, "catalog", &catalog, 3, NOW, false)?;
            Ok((ordinary, catalog))
        })
        .unwrap();

    drop(store);
    let clock = Clock::manual(NOW);
    let vault = Arc::new(Vault::default());
    let rt = runtime(
        Arc::new(open(f.root()).unwrap()),
        vault.clone(),
        clock.clone(),
    );
    let ordinary_request = json!({"flow_install_id":ordinary,"flow_version":1});
    let catalog_request = json!({"flow_install_id":catalog});
    let before = records(rt.store());
    assert_eq!(before.len(), 2);
    assert!(before[0].0.unwrap() > 1);
    assert_eq!(
        before[0],
        (
            before[0].0,
            ordinary,
            "one_version".into(),
            Some(1),
            false,
            "waiting".into()
        )
    );
    assert_eq!(
        before[1],
        (
            before[1].0,
            catalog,
            "all_versions".into(),
            None,
            true,
            "waiting".into()
        )
    );

    for reply in [
        Ok(json!({"status":"no_match"})),
        Err(WireError::TimedOut("test timeout".into())),
    ] {
        vault.expect(ordinary_request.clone(), reply);
        rt.drain_secret_revocations().unwrap();
        assert_eq!(records(rt.store()), before);
        vault.assert_done();
        clock.advance(10_000);
    }
    vault.expect(ordinary_request, Ok(json!({"status":"revoked","grants":0})));
    vault.expect(
        catalog_request,
        Err(WireError::Refused {
            code: "not_found".into(),
            message: "test refusal".into(),
        }),
    );
    rt.drain_secret_revocations().unwrap();
    vault.assert_done();
    let settled = records(rt.store());
    assert_eq!(settled[0].5, "confirmed");
    assert_eq!(settled[1].5, "definite_failure");
    clock.advance(31 * 24 * 60 * 60 * 1000);
    rt.drain_secret_revocations().unwrap();
    let cutoff = clock.now_ms() - 30 * 24 * 60 * 60 * 1000;
    assert!(
        !crate::run_retention::prune_history(rt.store(), cutoff, cutoff, |_| Vec::new()).unwrap()
    );
    rt.store().read(|conn| {
        assert!(!conn.query_row("SELECT EXISTS(SELECT 1 FROM outbox WHERE seq=?1)", [settled[0].0], |r| r.get::<_, bool>(0))?);
        assert!(conn.query_row("SELECT failure_code='restore_source_only' AND attempts=0 AND delivered_at IS NULL FROM outbox WHERE seq=1", [], |r| r.get::<_, bool>(0))?);
        Ok(())
    }).unwrap();
    assert_eq!(records(rt.store()), settled);
}

fn secret_revocation_fixture_donor(store: &Store) {
    store
        .write(|tx| {
            secret_revocation::enqueue_catalog_attempt(tx, "donor", "donor-id", 1, 1, false)
        })
        .unwrap();
}

fn assert_pending(store: &Store, seq: i64, attempts: u32) {
    store.read(|conn| {
        assert!(conn.query_row(
            "SELECT delivered_at IS NULL AND failed_at IS NULL AND attempts=?2 FROM outbox WHERE seq=?1",
            params![seq, attempts], |r| r.get::<_, bool>(0),
        )?);
        Ok(())
    }).unwrap();
}

fn queue_version_cleanup(store: &Store, flow: &str) -> (String, i64) {
    store
        .write(|tx| {
            let id = cards::mint_install_id(tx)?;
            approved(tx, flow, 1, &id)?;
            secret_revocation::enqueue(tx, flow, Some(1), false, NOW)?;
            let seq = tx.query_row("SELECT seq FROM outbox WHERE flow_id=?1", [flow], |row| {
                row.get(0)
            })?;
            Ok((id, seq))
        })
        .unwrap()
}

#[test]
fn removal_tracking_missing_header_or_record_cannot_authorize_sending() {
    for sql in [
        "DELETE FROM undo_tracking",
        "DELETE FROM undo_removals",
        "DELETE FROM undo_tracking; DELETE FROM undo_removals",
    ] {
        let mut f = Fixture::new("tracking-missing-evidence");
        let store = release(&mut f);
        let (_, seq) = cleanup(&store);
        store.write(|tx| Ok(tx.execute_batch(sql)?)).unwrap();
        drop(store);

        let vault = Arc::new(Vault::default());
        let rt = runtime(Arc::new(open(f.root()).unwrap()), vault, Clock::manual(NOW));
        rt.drain_secret_revocations().unwrap();
        assert_pending(rt.store(), seq, 1);
    }
}

#[test]
fn removal_tracking_damage_before_or_during_send_is_not_settled() {
    for (damage_sql, persists_sql) in [
        (
            "UPDATE outbox SET body=json_remove(body,'$.request.flow_version') WHERE seq=?1",
            "SELECT json_type(body,'$.request.flow_version') IS NULL FROM outbox WHERE seq=?1",
        ),
        (
            "UPDATE outbox SET body=json_set(body,'$.request.flow_version',2) WHERE seq=?1",
            "SELECT json_extract(body,'$.request.flow_version')=2 FROM outbox WHERE seq=?1",
        ),
        (
            "UPDATE undo_removals SET digest=zeroblob(32) WHERE seq=?1",
            "SELECT digest=zeroblob(32) FROM undo_removals WHERE seq=?1",
        ),
        (
            "UPDATE undo_removals SET install_id=CAST(X'80' AS TEXT) WHERE seq=?1",
            "SELECT hex(install_id)='80' FROM undo_removals WHERE seq=?1",
        ),
        (
            "UPDATE outbox SET body=CAST(X'80' AS TEXT) WHERE seq=?1",
            "SELECT hex(body)='80' FROM outbox WHERE seq=?1",
        ),
    ] {
        for in_flight in [false, true] {
            let mut f = Fixture::new("tracking-damaged-job");
            let store = release(&mut f);
            let (id, seq) = queue_version_cleanup(&store, "keys");
            let (other, other_seq) = queue_version_cleanup(&store, "other-keys");
            let damage = move |store: &Store| {
                store
                    .write(|tx| Ok(tx.execute(damage_sql, [seq])?))
                    .unwrap();
            };
            if !in_flight {
                damage(&store);
            }
            drop(store);
            let store = Arc::new(open(f.root()).unwrap());
            let vault = Arc::new(Vault::default());
            let clock = Clock::manual(NOW);
            if in_flight {
                vault.expect(
                    json!({"flow_install_id":id,"flow_version":1}),
                    Ok(json!({"status":"revoked","grants":1})),
                );
                let store = store.clone();
                *vault.during_send.lock().unwrap() = Some(Box::new(move || damage(&store)));
            }
            vault.expect(
                json!({"flow_install_id":other,"flow_version":1}),
                Ok(json!({"status":"revoked","grants":1})),
            );
            let rt = runtime(store, vault.clone(), clock.clone());
            rt.drain_secret_revocations().unwrap();
            vault.assert_done();
            assert_pending(rt.store(), seq, 1);
            rt.store().read(|conn| {
                assert!(conn.query_row(persists_sql, [seq], |r| r.get::<_, bool>(0))?, "{damage_sql}");
                assert!(conn.query_row(
                    "SELECT disposition='waiting' AND retry_at=?2 FROM undo_removals JOIN outbox USING(seq) WHERE seq=?1",
                    params![seq, NOW + 1000], |r| r.get::<_, bool>(0),
                )?);
                assert!(conn.query_row(
                    "SELECT disposition='confirmed' AND delivered_at=?2 FROM undo_removals JOIN outbox USING(seq) WHERE seq=?1",
                    params![other_seq, NOW], |r| r.get::<_, bool>(0),
                )?);
                Ok(())
            }).unwrap();
            clock.advance(10_000);
            rt.drain_secret_revocations().unwrap();
            assert_pending(rt.store(), seq, 2);
        }
    }
}

#[test]
fn removal_tracking_transfer_authority_never_falls_back_to_local_evidence() {
    for tracking in [false, true] {
        for in_flight in [false, true] {
            let mut f = Fixture::new("tracking-misclassified-transfer");
            let released = if tracking {
                Some(release(&mut f))
            } else {
                None
            };
            let store = released.as_ref().unwrap_or_else(|| f.store());
            let (id, seq) = queue_version_cleanup(store, "keys");
            let request = json!({"flow_install_id":id,"flow_version":1});
            let attach_authority = move |store: &Store| {
                store.write(|tx| {
                    // Presence identifies this as a transfer, even if its digest is damaged.
                    tx.execute_batch("INSERT INTO undo_exchanges VALUES ('exchange','other-run',1,2,zeroblob(32));")?;
                    tx.execute("INSERT INTO undo_denials VALUES ('exchange',0,'keys',?1,'one_version',1)", [&id])?;
                    tx.execute("INSERT INTO undo_transfer_authority VALUES (?1,'exchange',0,'keys',?2,'one_version',1,1,0,0,zeroblob(32))", params![seq, id])?;
                    Ok(())
                }).unwrap();
            };
            if !in_flight {
                attach_authority(store);
            }
            drop(released);
            if !tracking {
                drop(f.take_reopened());
            }
            let store = Arc::new(open(f.root()).unwrap());
            let vault = Arc::new(Vault::default());
            if in_flight {
                vault.expect(request, Ok(json!({"status":"revoked","grants":1})));
                let store = store.clone();
                *vault.during_send.lock().unwrap() =
                    Some(Box::new(move || attach_authority(&store)));
            }
            let rt = runtime(store, vault.clone(), Clock::manual(NOW));
            rt.drain_secret_revocations().unwrap();
            vault.assert_done();
            assert_pending(rt.store(), seq, 1);
            if tracking {
                assert_eq!(records(rt.store())[0].5, "waiting");
            }
        }
    }
}

#[test]
fn removal_tracking_reply_recheck_propagates_database_failure() {
    let mut f = Fixture::new("tracking-recheck-read-error");
    let store = Arc::new(release(&mut f));
    let (id, seq) = queue_version_cleanup(&store, "keys");
    let vault = Arc::new(Vault::default());
    vault.expect(
        json!({"flow_install_id":id,"flow_version":1}),
        Ok(json!({"status":"revoked","grants":1})),
    );
    let during_send = store.clone();
    *vault.during_send.lock().unwrap() = Some(Box::new(move || {
        during_send
            .write(|tx| Ok(tx.execute_batch("DROP TABLE undo_removals")?))
            .unwrap();
    }));
    let rt = runtime(store, vault.clone(), Clock::manual(NOW));
    assert!(matches!(
        rt.drain_secret_revocations(),
        Err(crate::CoreError::Store(message)) if message.contains("no such table: undo_removals")
    ));
    vault.assert_done();
    assert_pending(rt.store(), seq, 0);
}

#[test]
fn removal_tracking_provenance_distinguishes_copied_local_and_unclassified() {
    let mut f = Fixture::new("tracking-provenance");
    f.store()
        .write(|tx| {
            approved(tx, "copied", 1, "donor-keys")?;
            tx.execute(
                "UPDATE flows SET state='disabled',disabled_by='operator',disabled_at=1,disabled_reason='paused' WHERE flow_id='copied'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    let store = release(&mut f);
    store.write(|tx| {
        assert!(tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM undo_copied_installs WHERE flow_id='copied' AND version=1 AND source='ordinary' AND install_id='donor-keys')",
            [], |r| r.get::<_, bool>(0),
        )?);
        assert!(!tx.query_row("SELECT EXISTS(SELECT 1 FROM local_install_ids WHERE install_id='donor-keys')", [], |r| r.get::<_, bool>(0))?);
        assert!(install::revoke(tx, "copied", 1, "test copied revoke", NOW)?);

        approved(tx, "unknown", 1, "lost-local-proof")?;
        assert!(install::revoke(tx, "unknown", 1, "test lost proof", NOW)?);

        let own = cards::mint_install_id(tx)?;
        approved(tx, "own", 1, &own)?;
        secret_revocation::retire_approved(tx, "own", NOW)?;
        Ok(())
    }).unwrap();
    let records = records(&store);
    assert_eq!(records.len(), 2);
    assert_eq!(
        records[0],
        (
            None,
            "lost-local-proof".into(),
            "one_version".into(),
            Some(1),
            false,
            "unclassified".into()
        )
    );
    assert!(records[1].0.is_some());
    assert_eq!(records[1].5, "waiting");
    assert_ne!(records[1].1, "donor-keys");
}

#[test]
fn removal_tracking_only_new_preparation_rebinds_and_quarantines_pending_work() {
    let mut f = Fixture::new("tracking-new-preparation");
    let first = prepare(f.store(), INPUTS).unwrap();
    drop(f.take_reopened());
    let held = open(f.root()).unwrap();
    let (id, seq) = cleanup(&held);
    let before = records(&held);
    assert_eq!(prepare(&held, INPUTS).unwrap(), first);
    assert_eq!(records(&held), before);
    drop(held);
    let store = finish_and_reopen(&f, INPUTS.run_id);
    assert_eq!(records(&store), before);

    let next = Inputs {
        run_id: "next-tracking-restore",
        restored_at_ms: 500,
        ..INPUTS
    };
    prepare(&store, next).unwrap();
    assert!(records(&store).is_empty());
    store.read(|conn| {
        assert!(conn.query_row("SELECT run_id=?1 AND restored_at_ms=500 FROM undo_tracking", [next.run_id], |r| r.get::<_, bool>(0))?);
        assert!(conn.query_row("SELECT delivered_at IS NULL AND failure_code='restore_source_only' AND json_extract(body,'$.request.flow_install_id')=?2 FROM outbox WHERE seq=?1",
            params![seq, id], |r| r.get::<_, bool>(0))?);
        Ok(())
    }).unwrap();
    drop(store);
    let rt = runtime(
        Arc::new(finish_and_reopen(&f, next.run_id)),
        Arc::new(Vault::default()),
        Clock::manual(NOW),
    );
    rt.drain_secret_revocations().unwrap();
}
