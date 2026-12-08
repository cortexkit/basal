use super::*;

use basal_core::packages::PackageReconciler;
use basal_host::consent::{InstallAnswer, InstallChoice, InstallKind};
use basal_host::core_consent::CoreConsent;
use basal_host::flow_scope::ScopeSession;
use std::sync::atomic::AtomicBool;
use subc_protocol::scope::{ScopeEnd, ScopeRecord, ScopeRecordResult};

pub(super) fn wait_for(mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !condition() {
        assert!(
            Instant::now() < deadline,
            "catalog card operation did not settle"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}

struct CardPeer {
    db: PathBuf,
    requests: Mutex<Vec<Value>>,
    vault: Mutex<Vec<Value>>,
    answers: Mutex<Vec<Value>>,
    scopes: Mutex<Vec<ScopeRecord>>,
    ends: Mutex<Vec<ScopeEnd>>,
    synced: AtomicBool,
    never_sent: AtomicUsize,
    refuse_card: AtomicUsize,
    refuse: bool,
}

impl CardPeer {
    fn new(db: &Path) -> Self {
        Self {
            db: db.into(),
            requests: Mutex::default(),
            vault: Mutex::default(),
            answers: Mutex::default(),
            scopes: Mutex::default(),
            ends: Mutex::default(),
            synced: AtomicBool::default(),
            never_sent: 0.into(),
            refuse_card: 0.into(),
            refuse: false,
        }
    }

    fn answer(&self, n: usize, choice: Option<&str>) -> Value {
        let request = self.requests.lock().unwrap()[n - 1].clone();
        let mut record = json!({"kind":"flow_install","flow_install":request["flow_install"],
            "binding":request["binding"],"dedup_key":request["dedup_key"],"elicitation_id":format!("card-{n}"),
            "on_expiry":"deny","state":"expired"});
        if let Some(choice) = choice {
            record["state"] = json!("answered");
            record["answered_choice_id"] = json!(choice);
        }
        self.answers.lock().unwrap().push(record.clone());
        record
    }
}

impl Transport for CardPeer {
    fn catalog(&self) -> Result<Value, WireError> {
        Ok(
            json!({"modules":[{"module_id":"cingulate","capabilities":{"provides":["consent/v1"]}},
            {"module_id":"prefrontal","capabilities":{"provides":["flow-scopes/v1"]}}]}),
        )
    }

    fn flow_scope_session(&self) -> Option<ScopeSession> {
        Some(ScopeSession {
            connection: 1,
            synced: self.synced.load(Ordering::Acquire),
        })
    }

    fn publish_flow_scopes(
        &self,
        _: ScopeSession,
        records: Vec<ScopeRecord>,
        ends: Vec<ScopeEnd>,
    ) -> Result<Vec<ScopeRecordResult>, WireError> {
        assert_not_in_store_write();
        let results = records
            .iter()
            .map(|record| {
                serde_json::from_value(json!({
            "ref":record.scope_ref,"scope_epoch":record.scope_epoch,"outcome":"created","version":1,
        })).unwrap()
            })
            .collect();
        self.scopes.lock().unwrap().extend(records);
        self.ends.lock().unwrap().extend(ends);
        self.synced.store(true, Ordering::Release);
        Ok(results)
    }

    fn management(&self, module: &str, method: &str, params: Value) -> Result<Value, WireError> {
        match (module, method) {
            ("claustrum", "secret.request_flow_approval") => {
                assert_not_in_store_write();
                let id = params["flow"]["install_id"].as_str().unwrap();
                let started: bool = Connection::open(&self.db).unwrap().query_row(
                    "SELECT statements_requested=1 AND request IS NULL FROM catalog_copy_cards WHERE install_id=?1", [id], |r| r.get(0),
                ).unwrap();
                assert!(
                    started,
                    "the vault call must follow the committed request mark"
                );
                self.vault.lock().unwrap().push(params.clone());
                if self.refuse {
                    return Err(WireError::Refused {
                        code: "secret_vault_choice_required".into(),
                        message: "choose a credential".into(),
                    });
                }
                let bytes = json!({"v":"ck-secret-flow-statement/v1","flow":params["flow"],"request_id":"vault-1"}).to_string();
                let statement = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes);
                Ok(
                    json!({"status":"approval_required","request_id":"vault-1","statement_b64url":statement,"expires_at_ms":120000}),
                )
            }
            ("cingulate", "consent.request") => {
                assert_not_in_store_write();
                let mut requests = self.requests.lock().unwrap();
                requests.push(params);
                if consume(&self.never_sent) {
                    return Err(WireError::NeverSent(
                        "transport did not send the card".into(),
                    ));
                }
                if consume(&self.refuse_card) {
                    return Err(WireError::Refused {
                        code: "fixture_refusal".into(),
                        message: "card refused".into(),
                    });
                }
                Ok(json!({"elicitation_id":format!("card-{}", requests.len())}))
            }
            ("cingulate", "consent.answers") => {
                let since = params["since"].as_u64().unwrap() as usize;
                let answers = self.answers.lock().unwrap();
                Ok(json!({"records":&answers[since..],"cursor":answers.len()}))
            }
            ("cingulate", "consent.ack") => Ok(json!({"ok":true})),
            _ => panic!("unexpected call {module}/{method}"),
        }
    }

    fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
        panic!("catalog preparation must not invoke a tool")
    }
}

#[derive(Default)]
struct RevokeHost {
    calls: Mutex<Vec<Value>>,
}

impl basal_host::Host for RevokeHost {
    fn secret_revoke(&self, params: Value) -> Result<Value, WireError> {
        self.calls.lock().unwrap().push(params);
        Ok(json!({"status":"revoked","grants":0}))
    }

    fn classify(&self, _: &basal_proto::CallKind) -> basal_host::CallClass {
        panic!("no calls")
    }
    fn dispatch(
        &self,
        _: &basal_host::CallRequest,
    ) -> Result<basal_host::Dispatched, basal_host::TransportError> {
        panic!("no calls")
    }
    fn now_ms(&self) -> f64 {
        20000.0
    }
    fn random(&self) -> f64 {
        0.0
    }
    fn attach(&self, _: Arc<dyn basal_host::CompletionSink>) {}
}

fn read_state(module: &Module, card: &str) -> (String, String, bool) {
    module.rt.store().read(|c| Ok(c.query_row("SELECT state,install_id,send_result IS 'filed' FROM catalog_copy_cards WHERE card_id=?1", [card],
        |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?)).unwrap()
}

pub(super) fn filed<'a>(module: &Module, pending: &'a Value) -> &'a str {
    let card = pending["card_id"].as_str().unwrap();
    wait_for(|| read_state(module, card).2);
    card
}

fn count(module: &Module, table: &str) -> i64 {
    module
        .rt
        .store()
        .read(|c| Ok(c.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))?))
        .unwrap()
}

fn install_with_stored_secret(f: &Fixture) {
    let script = "return 1;";
    let mut manifest = manifest(1);
    install(f, manifest.clone(), script);
    // Published manifests cannot name vault entries. Seed an already bound
    // declaration to exercise the real vault path without relaxing intake.
    manifest["id"] = json!(ID);
    manifest["net"] = json!({"fetch":[{"host":"api.example.com"}]});
    manifest["secrets"] = json!([{"name":"example-key","target":{"scheme":"https","host":"api.example.com","path":"/data"},"methods":["GET"]}]);
    let stored = manifest.to_string();
    let hash = basal_core::ids::code_hash(script, &stored);
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute(
                "UPDATE catalog_installs SET manifest=?2,code_hash=?3 WHERE package=?1",
                rusqlite::params![ID, stored, hash.as_slice()],
            )?;
            Ok(())
        })
        .unwrap();
}

fn install(f: &Fixture, manifest: Value, script: &str) {
    f.generation(1, vec![f.version(NAME, "1.0.0", manifest, script)]);
    f.apply().unwrap();
    assert_eq!(f.installed(), [(ID.into(), 1)]);
}

fn record_as_answer(record: &Value) -> InstallAnswer {
    InstallAnswer {
        kind: InstallKind::Flow,
        elicitation_id: record["elicitation_id"].as_str().unwrap().into(),
        dedup_key: record["dedup_key"].as_str().map(str::to_owned),
        subject: record["flow_install"]["flow_id"].as_str().unwrap().into(),
        version: 1,
        code_hash: record["flow_install"]["code_hash"].as_str().unwrap().into(),
        binding: record["binding"].clone(),
        attempt: record["binding"]["attempt"]
            .as_u64()
            .unwrap()
            .try_into()
            .unwrap(),
        choice: InstallChoice::Approved,
    }
}

fn reopen(
    f: Fixture,
    consent: Arc<dyn basal_host::Consent>,
    host: Arc<dyn basal_host::Host>,
    workers: bool,
) -> Fixture {
    drop(f.module);
    let module = Fixture::open_with(
        &f.entorhinal.db,
        f.catalog.clone(),
        f.entorhinal.clone(),
        consent,
        host,
        workers,
    );
    Fixture { module, ..f }
}

fn reserve_without_wake(module: &Module) -> Value {
    wait_for(|| module.catalog_filer_passes() == 1);
    module
        .rt
        .ensure_catalog_instance(PackageReconciler::Core, ID, AGENT, 1, false, false)
        .unwrap()
}

fn only_revokes(module: &Module, host: &RevokeHost, ids: &[&str]) {
    module.rt.drain_secret_revocations().unwrap();
    let expected: Vec<_> = ids.iter().map(|id| json!({"flow_install_id":id})).collect();
    assert_eq!(*host.calls.lock().unwrap(), expected);
    module.rt.store().read(|c| {
        let delivered: i64 = c.query_row("SELECT count(*) FROM outbox WHERE kind='secret.revoke_flow_grants' AND delivered_at IS NOT NULL", [], |r| r.get(0))?;
        assert_eq!(delivered, ids.len() as i64, "grants:0 is an answered revoke");
        Ok(())
    }).unwrap();
}

#[test]
fn catalog_copy_filer_is_asleep_on_an_empty_store() {
    let f = Fixture::new();
    wait_for(|| f.module.catalog_filer_passes() == 1);
    let writes = f.module.rt.store().write_transactions_for_test();
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(f.module.catalog_filer_passes(), 1);
    assert_eq!(f.module.rt.store().write_transactions_for_test(), writes);
}

#[test]
fn catalog_probe_allows_lookup_while_card_worker_writes() {
    let f = Fixture::new();
    install(&f, manifest(1), "return 1;");
    reserve_without_wake(&f.module);
    let (entered, writing) = std::sync::mpsc::channel();
    let (resume, release) = std::sync::mpsc::channel();
    f.module.rt.store().on_next_write_for_test(move || {
        if entered.send(std::thread::current().id()).is_ok() {
            let _ = release.recv_timeout(Duration::from_secs(5));
        }
    });
    f.module.wake_catalog_filer();
    assert_ne!(
        writing.recv_timeout(Duration::from_secs(5)).unwrap(),
        std::thread::current().id()
    );
    let agent = f.catalog.agent_id(AGENT).unwrap();
    resume.send(()).unwrap();
    assert_eq!(agent.as_deref(), Some(AGENT));
}

#[test]
fn catalog_copy_records_real_first_use_card_and_runs_catalog_bytes() {
    let f = Fixture::new();
    f.catalog.mock.add_named_agent(AGENT, "Catalog Alfonso");
    install(&f, manifest(1), "return 'from the catalog';");
    let peer = Arc::new(CardPeer::new(&f.entorhinal.db));
    let consent = Arc::new(CoreConsent::new(peer.clone()));
    let f = reopen(f, consent.clone(), Arc::new(MockHost::new()), true);
    let authority: Arc<dyn Transport> = peer.clone();
    f.module.rt.start_flow_scope_authority(&authority);
    let mut publisher = basal_core::flow_scope::ScopePublisher::default();
    assert!(!publisher.reconcile(&f.module.rt, peer.as_ref()));
    assert!(peer.scopes.lock().unwrap().is_empty());
    let pending = ensure(&f.module, ensure_params(1)).unwrap();
    let card = filed(&f.module, &pending);
    let request = &peer.requests.lock().unwrap()[0].clone();
    assert_eq!(request["flow_install"]["author"], json!({"operator":true}));
    assert!(
        request["facts"]
            .as_array()
            .unwrap()
            .contains(&json!({"label":"Runs as","value":"Catalog Alfonso"}))
    );
    vector(
        "first-use-card-request.json",
        &json!({"request":{"method":"consent.request","params":request}}),
    );
    assert_eq!(count(&f.module, "flows"), 0);
    let answer = peer.answer(1, Some("approve"));
    consent.poll_once().unwrap();
    assert_eq!(read_state(&f.module, card).0, "approved");
    assert_eq!(ensure(&f.module, ensure_params(1)).unwrap(), pending);
    assert_eq!(
        ensure(&f.module, ensure_params(2)).unwrap()["state"],
        "ensured"
    );
    assert!(
        f.module
            .rt
            .answer_install_on(
                &basal_host::DecisionPath::Consent("cingulate".into()),
                &record_as_answer(&answer)
            )
            .unwrap()
    );
    f.module
        .rt
        .store()
        .read(|c| {
            let use_call: (i64, String, String, String) = c.query_row(
                "SELECT use_rev,package,agent_id,call FROM catalog_use_calls",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )?;
            assert_eq!(use_call, (1, ID.into(), AGENT.into(), "set".into()));
            let active: bool = c.query_row(
                "SELECT state='active' AND version=1 FROM schedules WHERE flow_id=?1",
                [pending["flow_id"].as_str().unwrap()],
                |r| r.get(0),
            )?;
            assert!(active);
            Ok(())
        })
        .unwrap();
    assert_eq!(count(&f.module, "catalog_use_calls"), 1);
    assert_eq!(count(&f.module, "package_versions"), 0);
    assert!(
        !publisher.reconcile(&f.module.rt, peer.as_ref()),
        "{:?}",
        f.module.rt.flow_scope_issues()
    );
    let published = peer.scopes.lock().unwrap()[0].clone();
    assert_eq!(
        published.attributes.flow_id.as_deref(),
        pending["flow_id"].as_str()
    );
    assert_eq!(published.attributes.flow_version, Some(1));
    assert_eq!(
        published.attributes.flow_code_hash.as_deref(),
        request["flow_install"]["code_hash"].as_str()
    );
    assert_eq!(published.attributes.agent_id.as_deref(), Some(AGENT));
    f.module.rt.config().clock.advance(60_000);
    f.module.engine.run_until_idle(50).unwrap();
    let run: String = f
        .module
        .rt
        .store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT run_id FROM run_identities WHERE flow_id=?1",
                [pending["flow_id"].as_str().unwrap()],
                |r| r.get(0),
            )?)
        })
        .unwrap();
    let run = f.module.rt.run(&run).unwrap();
    assert_eq!(run.state, basal_core::model::RunState::Succeeded);
    assert_eq!(run.result.as_deref(), Some("\"from the catalog\""));

    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute("UPDATE catalog_copies SET intent='off'", [])?;
            Ok(())
        })
        .unwrap();
    assert!(!publisher.reconcile(&f.module.rt, peer.as_ref()));
    assert_eq!(peer.scopes.lock().unwrap().len(), 1);
    assert_eq!(peer.ends.lock().unwrap().len(), 1);
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute("UPDATE catalog_copies SET intent='on'", [])?;
            Ok(())
        })
        .unwrap();
    assert!(!publisher.reconcile(&f.module.rt, peer.as_ref()));
    assert_eq!(peer.scopes.lock().unwrap().len(), 2);
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute("UPDATE catalog_installs SET revoked_at=80000", [])?;
            Ok(())
        })
        .unwrap();
    assert!(!publisher.reconcile(&f.module.rt, peer.as_ref()));
    assert_eq!(peer.scopes.lock().unwrap().len(), 2);
    assert_eq!(peer.ends.lock().unwrap().len(), 2);
}

#[test]
fn catalog_copy_never_sent_reservation_is_filed_once_after_restart_and_retries_same_request() {
    let f = Fixture::new();
    install_with_stored_secret(&f);
    let pending = reserve_without_wake(&f.module);
    let card = pending["card_id"].as_str().unwrap();
    let old = read_state(&f.module, card);
    assert!(!old.2);
    let peer = Arc::new(CardPeer::new(&f.entorhinal.db));
    peer.never_sent.store(1, Ordering::Release);
    let consent = Arc::new(CoreConsent::new(peer.clone()));
    let f = reopen(f, consent, Arc::new(MockHost::new()), false);
    assert_eq!(filed(&f.module, &pending), card);
    assert_eq!(read_state(&f.module, card).1, old.1);
    assert_eq!(count(&f.module, "catalog_copy_cards"), 1);
    assert_eq!(peer.vault.lock().unwrap().len(), 1);
    let requests = peer.requests.lock().unwrap();
    assert_eq!(requests.len(), 2, "one never_sent and one accepted filing");
    assert_eq!(requests[0], requests[1]);
    assert_eq!(
        requests[1]["flow_install"]["flow_identity"]["install_id"],
        old.1
    );
}

#[test]
fn catalog_copy_interrupted_ensure_waits_for_next_generation_before_refiling() {
    let f = Fixture::new();
    install_with_stored_secret(&f);
    wait_for(|| f.module.catalog_filer_passes() == 1);
    let pending = reserve_without_wake(&f.module);
    let card = pending["card_id"].as_str().unwrap();
    let old = read_state(&f.module, card).1;
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute(
                "UPDATE catalog_copy_cards SET statements_requested=1 WHERE card_id=?1",
                [card],
            )?;
            Ok(())
        })
        .unwrap();
    f.module.wake_catalog_filer();
    wait_for(|| f.module.catalog_filer_passes() == 2);
    assert_eq!(count(&f.module, "catalog_copy_cards"), 1);
    assert_eq!(read_state(&f.module, card).0, "pending");
    let host = Arc::new(RevokeHost::default());
    let peer = Arc::new(CardPeer::new(&f.entorhinal.db));
    let consent = Arc::new(CoreConsent::new(peer.clone()));
    let f = reopen(f, consent.clone(), host.clone(), false);
    assert_eq!(count(&f.module, "catalog_copy_cards"), 2);
    assert_eq!(read_state(&f.module, card).0, "withdrawn");
    wait_for(|| f.module.catalog_filer_passes() == 1);
    assert_eq!(ensure(&f.module, ensure_params(1)).unwrap(), pending);
    assert!(peer.vault.lock().unwrap().is_empty());
    only_revokes(&f.module, &host, &[&old]);
    let next = ensure(&f.module, ensure_params(2)).unwrap();
    let new = filed(&f.module, &next);
    assert_ne!(card, new);
    assert_ne!(read_state(&f.module, new).1, old);
    assert_eq!(ensure(&f.module, ensure_params(3)).unwrap()["card_id"], new);
    peer.answer(1, Some("decline"));
    consent.poll_once().unwrap();
    for generation in [1, 2] {
        let declined = ensure(&f.module, ensure_params(generation)).unwrap();
        assert_eq!(declined["state"], "declined");
        assert_eq!(declined["card_id"], new);
    }
    assert_eq!(count(&f.module, "flows"), 0);
    let floor: i64 = f
        .module
        .rt
        .store()
        .read(|c| {
            Ok(
                c.query_row("SELECT declined_generation FROM catalog_copies", [], |r| {
                    r.get(0)
                })?,
            )
        })
        .unwrap();
    assert_eq!(
        floor, 2,
        "a later ensure did not reserve the recovered card"
    );
}

#[test]
fn catalog_copy_records_real_nonretryable_vault_refusal() {
    let f = Fixture::new();
    install_with_stored_secret(&f);
    let peer = Arc::new(CardPeer {
        refuse: true,
        ..CardPeer::new(&f.entorhinal.db)
    });
    let consent = Arc::new(CoreConsent::new(peer.clone()));
    let f = reopen(f, consent, Arc::new(MockHost::new()), false);
    let pending = ensure(&f.module, ensure_params(1)).unwrap();
    wait_for(|| read_state(&f.module, pending["card_id"].as_str().unwrap()).0 == "refused");
    let refusal = ensure_sample(&f, "ensure-refused-vault.json", 2).unwrap_err();
    assert_eq!(refusal.code, "secret_vault_choice_required");
    let generation: i64 = f
        .module
        .rt
        .store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT generation FROM catalog_ensure_generations",
                [],
                |r| r.get(0),
            )?)
        })
        .unwrap();
    assert_eq!(generation, 1);
    assert_eq!(count(&f.module, "catalog_copy_cards"), 1);
    assert_eq!(count(&f.module, "flows"), 0);
    assert!(peer.requests.lock().unwrap().is_empty());
    assert_eq!(peer.vault.lock().unwrap().len(), 1);
}

#[test]
fn catalog_copy_decline_survives_restart_and_late_approval_revokes_only_its_attempt() {
    use basal_host::DecisionPath::Consent;
    let f = Fixture::new();
    install_with_stored_secret(&f);
    let host = Arc::new(RevokeHost::default());
    let peer = Arc::new(CardPeer::new(&f.entorhinal.db));
    let consent = Arc::new(CoreConsent::new(peer.clone()));
    let f = reopen(f, consent.clone(), host.clone(), false);
    let pending = ensure(&f.module, ensure_params(1)).unwrap();
    let card = filed(&f.module, &pending);
    let old = read_state(&f.module, card).1;
    peer.answer(1, Some("decline"));
    consent.poll_once().unwrap();
    only_revokes(&f.module, &host, &[&old]);
    let f = reopen(f, consent.clone(), host.clone(), false);
    for generation in [0, 1] {
        let reply = ensure(&f.module, ensure_params(generation)).unwrap();
        assert_eq!(reply["state"], "declined");
        assert_eq!(reply["card_id"], card);
    }
    assert_eq!(count(&f.module, "flows"), 0);
    let fresh = ensure(&f.module, ensure_params(2)).unwrap();
    let new = filed(&f.module, &fresh);
    assert_ne!(card, new);
    assert_ne!(read_state(&f.module, new).1, old);
    peer.answer(1, Some("approve"));
    consent.poll_once().unwrap();
    only_revokes(&f.module, &host, &[&old, &old]);
    assert_eq!(count(&f.module, "flows"), 0);
    assert_eq!(read_state(&f.module, new).0, "pending");
    let answer = peer.answer(2, Some("approve"));
    consent.poll_once().unwrap();
    assert_eq!(read_state(&f.module, new).0, "approved");
    assert!(
        f.module
            .rt
            .answer_install_on(&Consent("cingulate".into()), &record_as_answer(&answer))
            .unwrap()
    );
    only_revokes(&f.module, &host, &[&old, &old]);
}

#[test]
fn catalog_copy_expired_or_refused_attempt_gets_a_new_card_at_next_generation() {
    for expired in [true, false] {
        let f = Fixture::new();
        install_with_stored_secret(&f);
        let host = Arc::new(RevokeHost::default());
        let peer = Arc::new(CardPeer::new(&f.entorhinal.db));
        if !expired {
            peer.refuse_card.store(1, Ordering::Release);
        }
        let consent = Arc::new(CoreConsent::new(peer.clone()));
        let f = reopen(f, consent.clone(), host.clone(), false);
        let pending = ensure(&f.module, ensure_params(1)).unwrap();
        let card = pending["card_id"].as_str().unwrap();
        let old = read_state(&f.module, card).1;
        if expired {
            filed(&f.module, &pending);
            peer.answer(1, None);
            consent.poll_once().unwrap();
            assert_eq!(read_state(&f.module, card).0, "expired");
        } else {
            wait_for(|| read_state(&f.module, card).0 == "refused");
        }
        only_revokes(&f.module, &host, &[&old]);
        let fresh = ensure(&f.module, ensure_params(2)).unwrap();
        let new = filed(&f.module, &fresh);
        assert_ne!(card, new);
        assert_ne!(read_state(&f.module, new).1, old);
        assert_eq!(count(&f.module, "catalog_copy_cards"), 2);
    }
}

#[test]
fn catalog_copy_interrupted_update_refiles_without_an_ensure() {
    let f = Fixture::new();
    install_with_stored_secret(&f);
    let pending = reserve_without_wake(&f.module);
    let card = pending["card_id"].as_str().unwrap();
    let old = read_state(&f.module, card).1;
    // Seed the update attempt that an install generation would reserve.
    f.module.rt.store().write(|tx| {
        tx.execute("UPDATE catalog_copy_cards SET origin='update',ensure_generation=NULL,statements_requested=1 WHERE card_id=?1", [card])?;
        tx.execute("UPDATE catalog_copies SET update_version=1", [])?;
        Ok(())
    }).unwrap();
    let host = Arc::new(RevokeHost::default());
    let peer = Arc::new(CardPeer::new(&f.entorhinal.db));
    let consent = Arc::new(CoreConsent::new(peer.clone()));
    let f = reopen(f, consent, host.clone(), false);
    let fresh: String = f
        .module
        .rt
        .store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT card_id FROM catalog_copy_cards WHERE origin='update' AND state='pending'",
                [],
                |r| r.get(0),
            )?)
        })
        .unwrap();
    wait_for(|| read_state(&f.module, &fresh).2);
    assert_ne!(fresh, card);
    assert_eq!(peer.requests.lock().unwrap().len(), 1);
    only_revokes(&f.module, &host, &[&old]);
}

#[test]
fn catalog_copy_decision_fence_blocks_collision_retirement_and_supersession() {
    for reason in [
        "collision",
        "retirement",
        "supersession",
        "revoked_version",
        "held",
        "detached",
        "intent_changed",
    ] {
        let f = Fixture::new();
        install(&f, manifest(1), "return 1;");
        let pending = ensure(&f.module, ensure_params(1)).unwrap();
        let card = filed(&f.module, &pending);
        let id = pending["flow_id"].as_str().unwrap();
        f.module.rt.store().write(|tx| {
            match reason {
                "collision" => { tx.execute("INSERT INTO flows(flow_id,owner,created_at) VALUES (?1,'unrelated',1)", [id])?; }
                "retirement" => { return Ok(()); }
                "supersession" => basal_core::cards::supersede_catalog_attempt(tx, card, 20_000)?,
                "revoked_version" => { tx.execute("UPDATE catalog_installs SET revoked_at=20000 WHERE package=?1", [ID])?; }
                "held" => { tx.execute("INSERT INTO agent_move_holds(agent_id,kind,cut_id,at) VALUES (?1,'frozen','fixture',20000)", [AGENT])?; }
                "detached" => { tx.execute("UPDATE catalog_copies SET detach_generation=1", [])?; }
                "intent_changed" => { tx.execute("UPDATE catalog_copies SET intent_seq=intent_seq+1", [])?; }
                _ => unreachable!(),
            }
            Ok(())
        }).unwrap();
        if reason == "retirement" {
            f.module
                .rt
                .observe_agent_identity(AGENT, basal_host::identity_watch::AgentIdentity::Retired)
                .unwrap();
        }
        assert!(
            f.consent
                .decide(card, basal_host::consent::CardDecision::Approve, "operator")
        );
        assert_eq!(
            read_state(&f.module, card).0,
            if reason == "retirement" {
                "refused"
            } else {
                "stale"
            },
            "{reason}"
        );
        assert_eq!(count(&f.module, "catalog_use_calls"), 0, "{reason}");
        assert_eq!(count(&f.module, "flows"), i64::from(reason == "collision"));
        if reason == "collision" {
            f.module
                .rt
                .store()
                .read(|c| {
                    let owner: (String, Option<String>, Option<u32>) = c.query_row(
                        "SELECT owner,package,approved_version FROM flows WHERE flow_id=?1",
                        [id],
                        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                    )?;
                    assert_eq!(owner, ("unrelated".into(), None, None));
                    Ok(())
                })
                .unwrap();
        }
    }
}

#[test]
fn catalog_copy_supersede_enqueues_revoke_before_and_after_a_late_approval() {
    let f = Fixture::new();
    install_with_stored_secret(&f);
    let host = Arc::new(RevokeHost::default());
    let peer = Arc::new(CardPeer::new(&f.entorhinal.db));
    let consent = Arc::new(CoreConsent::new(peer.clone()));
    let f = reopen(f, consent.clone(), host.clone(), false);
    let pending = ensure(&f.module, ensure_params(1)).unwrap();
    let card = filed(&f.module, &pending);
    let old = read_state(&f.module, card).1;
    f.module
        .rt
        .store()
        .write(|tx| basal_core::cards::supersede_catalog_attempt(tx, card, 20_000))
        .unwrap();
    assert_eq!(read_state(&f.module, card).0, "superseded");
    // A late approval needs its own revoke even if the first is in flight.
    peer.answer(1, Some("approve"));
    consent.poll_once().unwrap();
    assert_eq!(read_state(&f.module, card).0, "stale");
    only_revokes(&f.module, &host, &[&old, &old]);
    assert_eq!(count(&f.module, "flows"), 0);
}
