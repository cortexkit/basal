use std::path::PathBuf;
use std::sync::Arc;

use basal_host::MockCatalog;
use rusqlite::{Connection, OpenFlags};

use super::{
    Vault, approved, begin_ordinary, close_ordinary, deliver, prepare_ordinary, send_ordinary,
};
use crate::restore_at_rest::undo::{
    ApplyInputs, ApplyOutcome, CapturedUndoEffects, RemovalDisposition, RemovalScope,
    RemovalSource, ReplacementUse, UndoEffects, apply, capture,
};
use crate::restore_at_rest::{
    FinishDecision, FinishOutcome, Inputs, ReleaseChoice, finish, prepare, review,
};
use crate::{Clock, Config, Durability, NoHooks, Runtime, Store};
use serde_json::json;

#[path = "exchange_tests/copied.rs"]
mod copied;
#[path = "exchange_tests/events.rs"]
mod events;
#[path = "exchange_tests/transferred.rs"]
mod transferred;
#[path = "exchange_tests/used.rs"]
mod used;

const PLACED: i64 = 60_000;
const UNDONE: i64 = 62_000;
const PLACEMENT: Inputs<'static> = Inputs {
    run_id: "replacement-a",
    this_computer: true,
    restored_at_ms: PLACED,
    read_at_ms: PLACED + 1,
};

struct Disk(PathBuf);

impl Disk {
    fn new(name: &str) -> Self {
        Self(crate::test_support::timestamp_scratch(
            "undo-exchange",
            &name.replace(':', "-"),
        ))
    }

    fn db(&self) -> PathBuf {
        self.0.join("core.db")
    }

    fn backup(source: &Store, name: &str) -> Self {
        let copy = Self::new(name);
        source
            .read(|conn| Ok(conn.execute("VACUUM INTO ?1", [copy.db().to_str().unwrap()])?))
            .unwrap();
        copy
    }

    fn stopped(&self) -> Store {
        Store::open(self.db(), Durability::throwaway()).unwrap()
    }

    fn serving(&self) -> Arc<Store> {
        Arc::new(Store::open_serving(self.db(), Durability::throwaway()).unwrap())
    }

    fn runtime(&self, vault: &Arc<Vault>, now: i64) -> Runtime {
        let store = self.serving();
        let config = Config {
            clock: Clock::manual(now),
            install_gate: crate::InstallGate::Off,
            ..Config::default()
        };
        let catalog = Arc::new(MockCatalog::standard());
        catalog.add_agent("exchange-agent");
        catalog.add_agent("operator");
        catalog.add_agent("local:direct");
        catalog.set_event(
            "source",
            "changed",
            1,
            basal_host::EventDecl {
                headers: vec![],
                origin: basal_host::EventOrigin::External,
                body: basal_host::EventBody::Inline,
            },
        );
        let recovered = Runtime::recover_hosts(store.clone(), Arc::new(NoHooks), &config).unwrap();
        Runtime::for_restore_probe(
            store,
            Some(recovered),
            vault.clone(),
            catalog,
            vault.clone(),
            config,
        )
        .unwrap()
    }

    fn prepare(&self, placement: Inputs<'_>, choice: ReleaseChoice) {
        self.prepare_with_confirmed_key(placement, choice, None);
    }

    fn prepare_with_confirmed_key(
        &self,
        placement: Inputs<'_>,
        choice: ReleaseChoice,
        confirmed_flow: Option<&str>,
    ) {
        let staged = self.stopped();
        let summary = prepare(&staged, placement).unwrap();
        drop(staged);
        let held = self.serving();
        held.set_clock(Clock::manual(placement.read_at_ms));
        let snapshot = review::read_store(&held).unwrap().unwrap();
        let mut findings = review::cleared(&snapshot);
        if let Some(flow_id) = confirmed_flow {
            review::confirm_fixture_key(&mut findings, flow_id);
        }
        let joined = snapshot.join(&findings).unwrap();
        let decision = match (&joined, summary.held_flow_ids.is_empty()) {
            (_, true) => FinishDecision::NoReview,
            (review::Join::Review(review), false) => FinishDecision::Reviewed {
                review_id: review.review_id(),
                choice,
                findings: &findings,
            },
            (other, false) => panic!("expected a current review, got {other:?}"),
        };
        assert!(matches!(
            finish(&held, placement.run_id, decision).unwrap(),
            FinishOutcome::Recorded { .. }
        ));
    }

    fn capture(&self, placement: Inputs<'_>, undone_at: i64) -> CapturedUndoEffects {
        let conn =
            Connection::open_with_flags(self.db(), OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
        capture(&conn, placement.run_id, placement.restored_at_ms, undone_at).unwrap()
    }

    fn apply(
        &self,
        exchange_id: &str,
        placement: Inputs<'_>,
        undone_at: i64,
        handoff: &CapturedUndoEffects,
    ) {
        let bytes = handoff.effects.canonical_json();
        let effects: UndoEffects = serde_json::from_slice(&bytes).unwrap();
        let inputs = ApplyInputs {
            exchange_id,
            run_id: placement.run_id,
            restored_at_ms: placement.restored_at_ms,
            undone_at_ms: undone_at,
            effects_digest: handoff.digest,
        };
        assert_eq!(
            apply(&self.stopped(), inputs, &effects).unwrap(),
            ApplyOutcome::Applied
        );
    }
}

impl Drop for Disk {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn populate(store: &Store) {
    store
        .write(|tx| approved(tx, "original-fixture", 1, "original-fixture-id"))
        .unwrap();
}

#[test]
fn exchange_late_grant_replays_only_the_second_cleanup_on_the_original() {
    for replaced in [false, true] {
        let original = Disk::new("late-original");
        let vault = Arc::new(Vault::default());
        let rt = original.runtime(&vault, 1_000);
        populate(rt.store());
        let replacement = Disk::backup(rt.store(), "late-replacement");
        drop(rt);
        replacement.prepare(PLACEMENT, ReleaseChoice::KeepAllOff);

        let rt = Arc::new(replacement.runtime(&vault, UNDONE));
        let (attempt, answer) = send_ordinary(&rt, "replacement-keys", !replaced);
        close_ordinary(&rt, &attempt);
        let successor = replaced.then(|| {
            let next = begin_ordinary(&rt, "replacement-keys");
            prepare_ordinary(&rt, &next);
            assert_ne!(next.install_id, attempt.install_id);
            next
        });
        let request = json!({"flow_install_id":attempt.install_id,"flow_version":1});
        let ack = json!({"status":"revoked","grants":1});
        vault.expect(request.clone(), Ok(ack.clone()));
        let in_flight = rt.clone();
        *vault.during_send.lock().unwrap() = Some(Box::new(move || {
            assert!(deliver(&in_flight, &answer));
            assert!(deliver(&in_flight, &answer));
            if let Some(successor) = successor {
                assert_eq!(
                    in_flight.card(&successor.card.card_id).unwrap(),
                    Some(successor.card)
                );
            }
        }));
        rt.drain_secret_revocations().unwrap();
        vault.assert_done();
        drop(rt);

        let handoff = replacement.capture(PLACEMENT, UNDONE);
        let [first, second] = handoff.effects.removals() else {
            panic!("expected the initial and late cleanup obligations");
        };
        assert_ne!(first.source, second.source);
        for record in [first, second] {
            assert_eq!(record.install_id, attempt.install_id);
            assert_eq!(
                record.scope,
                RemovalScope::OneVersion {
                    version: 1.try_into().unwrap()
                }
            );
        }
        assert_eq!(first.disposition, RemovalDisposition::Confirmed);
        assert_eq!(second.disposition, RemovalDisposition::Waiting);
        original.apply("late-grant", PLACEMENT, UNDONE, &handoff);

        let returned = original.runtime(&vault, UNDONE);
        assert!(returned.flow("replacement-keys").unwrap().is_none());
        assert!(returned.flow("original-fixture").unwrap().is_some());
        vault.expect(request, Ok(ack));
        returned.drain_secret_revocations().unwrap();
        returned.drain_secret_revocations().unwrap();
        vault.assert_done();
    }
}
