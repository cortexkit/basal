use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use basal_host::consent::{
    CarriedApproval, InstallAnswer, InstallChoice, InstallKind, PreparedStatement,
};
use basal_host::flow_install_keys::{Identity, Status};
use basal_host::transport::WireError;
use basal_host::{
    CallClass, CallRequest, CompletionSink, DecisionPath, Dispatched, Host, MockCatalog,
    TransportError,
};
use basal_proto::CallKind;
use rusqlite::{Transaction, params};
use serde_json::{Value, json};

use crate::clock::Clock;
use crate::restore_at_rest::interrupted::tests::Fixture;
use crate::restore_at_rest::programs_tests::open;
use crate::restore_at_rest::{FinishDecision, FinishOutcome, Inputs, finish, prepare};
use crate::{Config, Result, Runtime, Store, cards, install, secret_revocation};

#[path = "apply_tests.rs"]
mod apply_api;
#[path = "copied_denial_tests.rs"]
mod copied_denials;
#[path = "denial_serving_tests.rs"]
mod denial_serving;
#[path = "denied_card_tests.rs"]
mod denied_cards;
#[path = "exchange_tests.rs"]
mod exchange;
#[path = "transferred_removal_tests.rs"]
mod transfers;

const INPUTS: Inputs<'static> = Inputs {
    run_id: "track-removals",
    this_computer: true,
    restored_at_ms: 10_000,
    read_at_ms: 11_000,
};
const NOW: i64 = 20_000;
const PROVIDER: &str = "approvals";

type VaultReply = std::result::Result<Value, WireError>;
type DuringSend = Box<dyn FnOnce() + Send>;

#[derive(Default)]
struct Vault {
    expected: Mutex<VecDeque<(Value, VaultReply)>>,
    expected_key_status: Mutex<Option<(Identity, Status)>>,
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
        assert!(
            self.expected_key_status.lock().unwrap().is_none(),
            "missing vault key status call"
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
    fn flow_install_key_status(&self, id: &Identity) -> std::result::Result<Status, WireError> {
        let (expected, reply) = self
            .expected_key_status
            .lock()
            .unwrap()
            .take()
            .expect("unexpected vault key status call");
        assert_eq!(id.flow_install_id, expected.flow_install_id);
        assert_eq!(id.flow_version, expected.flow_version);
        assert_eq!(id.flow_code_hash, expected.flow_code_hash);
        Ok(reply)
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
            "SELECT seq,install_id,scope,scope_version,catalog,disposition FROM undo_removals ORDER BY seq,install_id,scope_version",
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

fn begin_ordinary(rt: &Runtime, flow: &str) -> cards::FilingAttempt {
    match rt
        .begin_install_filing(
            InstallKind::Flow,
            flow,
            1,
            PROVIDER,
            &json!({}),
            cards::FilingOrigin::Basal,
        )
        .unwrap()
    {
        cards::Filing::Send(attempt) => attempt,
        other => panic!("expected a reserved attempt, got {other:?}"),
    }
}

fn send_ordinary(rt: &Runtime, flow: &str, known: bool) -> (cards::FilingAttempt, InstallAnswer) {
    rt.install(&crate::InstallRequest {
        script: "return 1;".into(),
        manifest: json!({"id":flow,"version":1,"purpose":"Test late grants",
            "explanation":"Tests revocation of a late grant against a mock vault.",
            "trigger":{"schedule":{"interval":"1h"}},
            "secrets":[{"name":"key","target":{"scheme":"https","host":"x.test","path":"/"},"methods":["GET"]}]}).to_string(),
        author: "operator".into(),
        loop_override: false,
    }).unwrap();
    let attempt = begin_ordinary(rt, flow);
    prepare_ordinary(rt, &attempt);
    let hash = crate::ids::hex(&attempt.card.code_hash);
    let sent = rt.mark_install_sending(&attempt).unwrap().unwrap();
    if known {
        assert!(
            !rt.finish_install_send(&attempt, &Ok("late-answer".into()))
                .unwrap()
        );
    }
    let answer = InstallAnswer {
        kind: InstallKind::Flow,
        elicitation_id: "late-answer".into(),
        dedup_key: sent["dedup_key"].as_str().map(str::to_owned),
        subject: flow.into(),
        version: 1,
        code_hash: hash,
        binding: sent["binding"].clone(),
        attempt: attempt.attempt,
        choice: InstallChoice::Approved,
        presence_verified: true,
    };
    (attempt, answer)
}

fn prepare_ordinary(rt: &Runtime, attempt: &cards::FilingAttempt) {
    let flow = &attempt.card.flow_id;
    let statement = PreparedStatement {
        request_id: "prepared-key".into(),
        carried: CarriedApproval::Statement {
            statement_b64url: "c3RhdGVtZW50".into(),
        },
        expires_at_ms: NOW + 100_000,
        requires_entry_card: false,
        requires_fleet_statement_card: false,
        fleet_key: None,
    };
    let hash = crate::ids::hex(&attempt.card.code_hash);
    assert!(
        rt.store_install_request(
            attempt,
            &json!({"dedup_key":format!("{flow}/{}", attempt.attempt),
        "binding":{"flow_id":flow,"attempt":attempt.attempt,"code_hash":hash,"version":1}}),
            &[statement]
        )
        .unwrap()
    );
}

fn deliver(rt: &Runtime, answer: &InstallAnswer) -> bool {
    rt.answer_install_on(&DecisionPath::Consent(PROVIDER.into()), answer)
        .unwrap()
}

fn close_ordinary(rt: &Runtime, attempt: &cards::FilingAttempt) {
    rt.store()
        .write(|tx| {
            cards::finish_attempt(tx, InstallKind::Flow, &attempt.card, "withdrawn", None, NOW)
        })
        .unwrap();
}

#[test]
fn late_cleanup_ordinary_reply_in_flight_cannot_settle_the_second_job() {
    for replaced in [false, true] {
        let mut f = Fixture::new("late-ordinary-cleanup");
        let vault = Arc::new(Vault::default());
        let rt = Arc::new(runtime(
            Arc::new(release(&mut f)),
            vault.clone(),
            Clock::manual(NOW),
        ));
        let (attempt, answer) = send_ordinary(&rt, "keys", !replaced);
        close_ordinary(&rt, &attempt);
        let successor = replaced.then(|| {
            let next = begin_ordinary(&rt, "keys");
            prepare_ordinary(&rt, &next);
            next
        });
        assert!(
            successor
                .as_ref()
                .is_none_or(|next| next.install_id != attempt.install_id)
        );

        let before = records(rt.store());
        assert_eq!(before.len(), 1);
        let first = before[0].0.unwrap();
        let request = json!({"flow_install_id":attempt.install_id,"flow_version":1});
        let ack = json!({"status":"revoked","grants":1});
        vault.expect(request.clone(), Ok(ack.clone()));
        let during_reply = rt.clone();
        *vault.during_send.lock().unwrap() = Some(Box::new(move || {
            assert_pending(during_reply.store(), first, 0);
            assert!(deliver(&during_reply, &answer));
            let both = records(during_reply.store());
            assert_eq!(both.len(), 2);
            assert_ne!(both[0].0, both[1].0);
            assert_eq!((&both[0].1, &both[0].5), (&both[1].1, &both[1].5));
            assert!(deliver(&during_reply, &answer));
            assert_eq!(records(during_reply.store()), both);
            if let Some(successor) = successor {
                assert_eq!(
                    during_reply.card(&successor.card.card_id).unwrap(),
                    Some(successor.card)
                );
                assert!(
                    matches!(during_reply.install_filing(InstallKind::Flow, "keys", 1).unwrap(), cards::Filing::Send(next) if next.install_id == successor.install_id)
                );
            }
        }));
        rt.drain_secret_revocations().unwrap();
        vault.assert_done();
        let after = records(rt.store());
        assert_eq!(after[0].5, "confirmed");
        assert_eq!(after[1].5, "waiting");
        assert_pending(rt.store(), after[1].0.unwrap(), 0);
        vault.expect(request, Ok(ack));
        rt.drain_secret_revocations().unwrap();
        vault.assert_done();
        assert_eq!(records(rt.store())[1].5, "confirmed");
    }
}

#[test]
fn late_cleanup_requires_exact_identity_and_ends_the_extra_provider_wake() {
    for known in [false, true] {
        let mut f = Fixture::new("late-exact-identity");
        let rt = runtime(
            Arc::new(release(&mut f)),
            Arc::new(Vault::default()),
            Clock::manual(NOW),
        );
        let (attempt, answer) = send_ordinary(&rt, "exact", known);
        close_ordinary(&rt, &attempt);
        assert!(matches!(
            rt.install_filing(InstallKind::Flow, "exact", 1).unwrap(),
            cards::Filing::New
        ));
        let wake = |provider, id| rt.catalog_answer_may_need_cleanup(provider, id).unwrap();
        assert!(wake(PROVIDER, &answer.elicitation_id));
        assert!(!wake("other-provider", &answer.elicitation_id));
        assert_eq!(wake(PROVIDER, "unrelated"), !known);

        let before = records(rt.store());
        let mut unrelated = answer.clone();
        unrelated.elicitation_id = "unrelated".into();
        if !known {
            unrelated.dedup_key = None;
        }
        deliver(&rt, &unrelated);
        let mut wrong_binding = answer.clone();
        wrong_binding.binding["restore_store"] = json!("copied-binding");
        deliver(&rt, &wrong_binding);
        let mut declined = answer.clone();
        declined.choice = InstallChoice::Declined;
        assert!(deliver(&rt, &declined));
        assert_eq!(records(rt.store()), before);

        assert!(deliver(&rt, &answer));
        assert_eq!(records(rt.store()).len(), 2);
        assert!(!wake(PROVIDER, &answer.elicitation_id));
        assert!(!wake(PROVIDER, "unrelated"));
    }
}

#[test]
fn late_cleanup_uses_the_receipt_learned_after_replacement() {
    let mut f = Fixture::new("late-receipt");
    let rt = runtime(
        Arc::new(release(&mut f)),
        Arc::new(Vault::default()),
        Clock::manual(NOW),
    );
    let (attempt, mut answer) = send_ordinary(&rt, "receipt", false);
    close_ordinary(&rt, &attempt);
    let next = begin_ordinary(&rt, "receipt");
    assert!(
        !rt.finish_install_send(&attempt, &Ok("late-answer".into()))
            .unwrap()
    );
    assert!(
        !rt.catalog_answer_may_need_cleanup(PROVIDER, "another-id")
            .unwrap()
    );
    let mut wrong_id = answer.clone();
    wrong_id.elicitation_id = "another-id".into();
    deliver(&rt, &wrong_id);
    assert_eq!(records(rt.store()).len(), 1);
    answer.dedup_key = None;
    assert!(deliver(&rt, &answer));
    assert_eq!(records(rt.store()).len(), 2);
    assert_eq!(rt.card(&next.card.card_id).unwrap(), Some(next.card));
}

#[test]
fn late_cleanup_catalog_scope_and_damaged_kind() {
    for damaged in [false, true] {
        let mut f = Fixture::new("late-catalog-cleanup");
        let vault = Arc::new(Vault::default());
        let rt = runtime(Arc::new(release(&mut f)), vault.clone(), Clock::manual(NOW));
        let hash = [7; 32];
        let binding = json!({"flow_id":"catalog", "version":1,"attempt":1,"code_hash":crate::ids::hex(&hash)});
        let install_id = rt.store().write(|tx| {
            let id = crate::catalog_copy_cards::reserve(tx, crate::catalog_copy_cards::Reservation {
                flow_id: "catalog", agent: "agent-a", version: 1, hash: &hash, intent_seq: 1,
                origin: "update", ensure_generation: None, now: NOW,
            })?;
            let install_id: String = tx.query_row(
                "UPDATE catalog_copy_cards SET provider=?2,request_id='catalog-answer',dedup_key='catalog-dedup',
                 binding=?3,send_result='filed',had_statements=1,request=?4 WHERE card_id=?1 RETURNING install_id",
                params![id, PROVIDER, binding.to_string(), json!({"require_presence":true}).to_string()], |r| r.get(0),
            )?;
            crate::catalog_copy_cards::supersede_catalog_attempt(tx, &id, NOW)?;
            if damaged {
                assert_eq!(tx.execute("UPDATE undo_ended_attempts SET catalog=0", [])?, 1);
            }
            Ok(install_id)
        }).unwrap();
        // Catalog answers arrive under the same wire kind as standalone flows.
        let answer = InstallAnswer {
            kind: InstallKind::Flow,
            elicitation_id: "catalog-answer".into(),
            dedup_key: None,
            subject: "catalog".into(),
            version: 1,
            code_hash: crate::ids::hex(&hash),
            binding,
            attempt: 1,
            choice: InstallChoice::Approved,
            presence_verified: true,
        };
        let mut unverified = answer.clone();
        unverified.presence_verified = false;
        assert!(deliver(&rt, &unverified));
        assert_eq!(records(rt.store()).len(), 1);
        assert!(deliver(&rt, &answer));
        assert!(deliver(&rt, &answer));
        let jobs = records(rt.store());
        assert_eq!(jobs.len(), if damaged { 1 } else { 2 });
        for job in jobs {
            assert_eq!(
                (&job.1, job.2.as_str(), job.3, job.4),
                (&install_id, "all_versions", None, true)
            );
            vault.expect(
                json!({"flow_install_id":install_id}),
                Ok(json!({"status":"revoked","grants":1})),
            );
        }
        rt.drain_secret_revocations().unwrap();
        vault.assert_done();
    }
}

#[test]
fn late_cleanup_revoked_card_only_cleans_the_old_id() {
    let mut f = Fixture::new("late-revoked-card");
    let rt = runtime(
        Arc::new(release(&mut f)),
        Arc::new(Vault::default()),
        Clock::manual(NOW),
    );
    let (attempt, answer) = send_ordinary(&rt, "revoked", true);
    rt.store()
        .write(|tx| install::revoke(tx, "revoked", 1, "test", NOW))
        .unwrap();
    rt.store()
        .write(|tx| {
            assert_eq!(
                tx.execute("UPDATE undo_ended_attempts SET catalog=1", [])?,
                1
            );
            Ok(())
        })
        .unwrap();
    assert!(deliver(&rt, &answer));
    assert_eq!(records(rt.store()).len(), 1, "damage cannot widen a revoke");
    rt.store()
        .write(|tx| Ok(tx.execute("UPDATE undo_ended_attempts SET catalog=0", [])?))
        .unwrap();
    // An ordinary revoke invalidates the version even though the retained
    // card row is still pending. Its answer cannot approve that version.
    assert!(deliver(&rt, &answer));
    assert!(deliver(&rt, &answer));
    let jobs = records(rt.store());
    assert_eq!(jobs.len(), 2);
    assert!(
        jobs.iter()
            .all(|job| job.1 == attempt.install_id && job.3 == Some(1))
    );
    assert_ne!(
        rt.card(&attempt.card.card_id).unwrap().unwrap().state,
        cards::CardState::Approved
    );
}

#[test]
fn late_cleanup_uninstall_withdraws_only_the_old_card_and_preserves_a_fresh_filing() {
    let mut f = Fixture::new("late-uninstalled-card");
    let vault = Arc::new(Vault::default());
    let rt = Arc::new(runtime(
        Arc::new(release(&mut f)),
        vault.clone(),
        Clock::manual(NOW),
    ));
    let (attempt, answer) = send_ordinary(&rt, "uninstalled", true);
    assert!(rt.uninstall_flow("uninstalled").unwrap());
    assert_eq!(
        rt.card(&attempt.card.card_id).unwrap().unwrap().state,
        cards::CardState::Withdrawn
    );
    let next = begin_ordinary(&rt, "uninstalled");
    assert_ne!(next.install_id, attempt.install_id);
    let before = records(rt.store());
    assert_eq!(before.len(), 1);
    assert_eq!((before[0].2.as_str(), before[0].3), ("all_versions", None));
    vault.expect(
        json!({"flow_install_id":attempt.install_id}),
        Ok(json!({"status":"revoked","grants":1})),
    );
    let answering = rt.clone();
    *vault.during_send.lock().unwrap() = Some(Box::new(move || {
        assert!(deliver(&answering, &answer));
        assert!(deliver(&answering, &answer));
        assert_eq!(answering.card(&next.card.card_id).unwrap(), Some(next.card));
        assert!(
            answering
                .flow("uninstalled")
                .unwrap()
                .unwrap()
                .approved_version
                .is_none()
        );
    }));
    rt.drain_secret_revocations().unwrap();
    let jobs = records(rt.store());
    assert_eq!(jobs.len(), 2);
    assert_eq!(jobs[0].5, "confirmed");
    assert_eq!(
        (&jobs[1].1, jobs[1].3, jobs[1].5.as_str()),
        (&attempt.install_id, Some(1), "waiting")
    );
    vault.expect(
        json!({"flow_install_id":attempt.install_id,"flow_version":1}),
        Ok(json!({"status":"revoked","grants":0})),
    );
    rt.drain_secret_revocations().unwrap();
    vault.assert_done();
}

#[test]
fn late_cleanup_approval_refused_at_the_version_floor() {
    let mut f = Fixture::new("late-stale-card");
    let rt = runtime(
        Arc::new(release(&mut f)),
        Arc::new(Vault::default()),
        Clock::manual(NOW),
    );
    let (attempt, answer) = send_ordinary(&rt, "stale", true);
    // Leave the old card pending to exercise the approval check itself,
    // rather than the normal supersession that closes it first.
    rt.store()
        .write(|tx| approved(tx, "stale", 2, &cards::mint_install_id(tx)?))
        .unwrap();
    assert!(records(rt.store()).is_empty());
    assert!(deliver(&rt, &answer));
    assert!(deliver(&rt, &answer));
    let jobs = records(rt.store());
    assert_eq!(jobs.len(), 1);
    assert_eq!((&jobs[0].1, jobs[0].3), (&attempt.install_id, Some(1)));
    assert_eq!(rt.flow("stale").unwrap().unwrap().approved_version, Some(2));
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
    let lost = store.write(|tx| {
        assert!(tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM undo_copied_installs WHERE flow_id='copied' AND version=1 AND source='ordinary' AND install_id='donor-keys')",
            [], |r| r.get::<_, bool>(0),
        )?);
        assert!(!tx.query_row("SELECT EXISTS(SELECT 1 FROM local_install_ids WHERE install_id='donor-keys')", [], |r| r.get::<_, bool>(0))?);
        assert!(install::revoke(tx, "copied", 1, "test copied revoke", NOW)?);

        let lost = cards::mint_install_id(tx)?;
        approved(tx, "unknown", 1, &lost)?;
        assert_eq!(tx.execute("DELETE FROM local_install_ids WHERE install_id=?1", [&lost])?, 1);
        assert!(install::revoke(tx, "unknown", 1, "test lost proof", NOW)?);

        let own = cards::mint_install_id(tx)?;
        approved(tx, "own", 1, &own)?;
        secret_revocation::retire_approved(tx, "own", NOW)?;
        Ok(lost)
    }).unwrap();
    let evidence = records(&store);
    assert_eq!(evidence.len(), 3);
    assert!(evidence.contains(&(
        None,
        "donor-keys".into(),
        "one_version".into(),
        Some(1),
        false,
        "denial_only".into()
    )));
    assert!(evidence.contains(&(
        None,
        lost,
        "one_version".into(),
        Some(1),
        false,
        "unclassified".into()
    )));
    assert!(evidence[2].0.is_some());
    assert_eq!(evidence[2].5, "waiting");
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
