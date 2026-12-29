use super::{card_manifest as manifest, *};

use basal_core::packages::PackageReconciler;
use basal_host::consent::{InstallAnswer, InstallChoice, InstallKind};
use basal_host::core_consent::CoreConsent;
use basal_host::flow_install_keys::Identity;
use basal_host::flow_scope::ScopeSession;
use sha2::{Digest, Sha256};
use std::sync::atomic::{AtomicBool, AtomicI64};
use subc_protocol::scope::{ScopeEnd, ScopeRecord, ScopeRecordResult};

#[path = "catalog_detach_tests.rs"]
mod detach;

#[path = "catalog_update_tests.rs"]
mod update;

#[path = "catalog_copy_schedule_tests.rs"]
mod schedules;

#[path = "catalog_key_wait_tests.rs"]
mod key_wait;

#[path = "catalog_grant_tests.rs"]
mod grants;

#[path = "catalog_retirement_tests.rs"]
mod retirement;

#[path = "../tests/support/entry_statement_filing.rs"]
mod entry_statement_filing;
use entry_statement_filing::FilingSample;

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

pub(super) struct CardPeer {
    db: PathBuf,
    requests: Mutex<Vec<Value>>,
    vault: Mutex<Vec<Value>>,
    secret_uses: Mutex<Vec<Value>>,
    revokes: Mutex<Vec<Value>>,
    answers: Mutex<Vec<Value>>,
    answer_reads: AtomicUsize,
    scopes: Mutex<Vec<ScopeRecord>>,
    ends: Mutex<Vec<ScopeEnd>>,
    synced: AtomicBool,
    never_sent: AtomicUsize,
    lose_reply: AtomicUsize,
    refuse_card: AtomicUsize,
    /// Cards that Approvals doesn't have any more.
    gone: Mutex<Vec<&'static str>>,
    /// Runs once after a card has arrived and before its reply.
    before_reply: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    refuse: bool,
    refuse_version: Option<u32>,
    check_secret_grants: bool,
    provider_refusal: Option<&'static str>,
    entry_statement_cards: bool,
    fleet_install_status: bool,
    install_status_replies: Mutex<std::collections::VecDeque<InstallStatusReply>>,
    entry_filing: Option<FilingSample>,
    split_vaults: bool,
    /// When the vault's prepared statements end.
    expires_at_ms: AtomicI64,
    /// Requests that never reach the vault.
    vault_never_sent: AtomicUsize,
    /// Requests that reach the vault, but whose reply is lost.
    vault_lose_reply: AtomicUsize,
    /// The only key whose requests are cut off, or `None` for every key.
    vault_cut_on: Option<&'static str>,
}

struct InstallStatusReply {
    for_install: Option<Identity>,
    result: Value,
}

impl CardPeer {
    pub(super) fn new(db: &Path) -> Self {
        Self {
            db: db.into(),
            requests: Mutex::default(),
            vault: Mutex::default(),
            secret_uses: Mutex::default(),
            revokes: Mutex::default(),
            answers: Mutex::default(),
            answer_reads: 0.into(),
            scopes: Mutex::default(),
            ends: Mutex::default(),
            synced: AtomicBool::default(),
            never_sent: 0.into(),
            lose_reply: 0.into(),
            refuse_card: 0.into(),
            gone: Mutex::default(),
            before_reply: Mutex::default(),
            refuse: false,
            refuse_version: None,
            check_secret_grants: false,
            provider_refusal: None,
            entry_statement_cards: false,
            fleet_install_status: false,
            install_status_replies: Mutex::default(),
            entry_filing: None,
            split_vaults: false,
            expires_at_ms: 120_000.into(),
            vault_never_sent: 0.into(),
            vault_lose_reply: 0.into(),
            vault_cut_on: None,
        }
    }

    pub(super) fn answer(&self, n: usize, choice: Option<&str>) -> Value {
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

    pub(super) fn request_count(&self) -> usize {
        self.requests.lock().unwrap().len()
    }

    pub(super) fn on_next_request(&self, notify: impl FnOnce() + Send + 'static) {
        assert!(
            self.before_reply
                .lock()
                .unwrap()
                .replace(Box::new(notify))
                .is_none()
        );
    }

    fn queue_install_status(&self, for_install: Option<Identity>, result: Value) {
        self.install_status_replies
            .lock()
            .unwrap()
            .push_back(InstallStatusReply {
                for_install,
                result,
            });
    }

    fn describe(
        &self,
        owner: &subc_protocol::Principal,
        reference: &str,
    ) -> Result<basal_host::ScopeDescription, basal_host::ScopeDescribeError> {
        assert!(
            !self
                .ends
                .lock()
                .unwrap()
                .iter()
                .any(|e| e.scope_ref == reference)
        );
        let scopes = self.scopes.lock().unwrap();
        let record = scopes
            .iter()
            .find(|r| r.scope_ref == reference)
            .expect("published head");
        Ok(serde_json::from_value(json!({"status":"live","scope_epoch":record.scope_epoch,"daemon_incarnation":"test",
            "owner_synced":true,"owner_configured":true,"scope":{"owner":owner,"ref":reference,
            "scope_epoch":record.scope_epoch,"kind":"head","owner_authorized":true,"attributes":record.attributes}})).unwrap())
    }
}

impl Transport for CardPeer {
    fn catalog(&self) -> Result<Value, WireError> {
        let mut provides = vec!["consent/v1"];
        if self.entry_statement_cards {
            provides.push("flow-install-entry-statements/v1");
        }
        if self.fleet_install_status {
            provides.push("flow-install-fleet-statements/v1");
        }
        let vault_provides = if self.fleet_install_status {
            vec!["secret-flow-install-status/v1"]
        } else {
            vec![]
        };
        Ok(
            json!({"modules":[{"module_id":"cingulate","capabilities":{"provides":provides}},
             {"module_id":"prefrontal","capabilities":{"provides":["flow-scopes/v1"]}},
             {"module_id":"claustrum","capabilities":{"provides":vault_provides}}]}),
        )
    }

    fn cached_catalog_snapshot(
        &self,
    ) -> Option<Arc<basal_host::catalog_snapshot::CatalogSnapshot>> {
        Some(
            basal_host::catalog_snapshot::CatalogSnapshot::from_value(self.catalog().unwrap())
                .unwrap(),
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
        if let Some(reply) = crate::unconfigured::no_waiting_reply(module, method, &params) {
            return Ok(reply);
        }
        match (module, method) {
            ("claustrum", "secret.flow_install_status") => {
                assert_not_in_store_write();
                assert!(self.fleet_install_status);
                assert!(self.vault.lock().unwrap().iter().any(|request| {
                    request["flow"]["install_id"] == params["flow_install_id"]
                        && request["flow"]["version"] == params["flow_version"]
                        && request["flow"]["code_hash"] == params["flow_code_hash"]
                }));
                let reply = self
                    .install_status_replies
                    .lock()
                    .unwrap()
                    .pop_front()
                    .expect("a queued status reply");
                if let Some(identity) = reply.for_install {
                    assert_eq!(params, serde_json::to_value(identity).unwrap());
                }
                Ok(reply.result)
            }
            ("claustrum", "secret.use") => {
                if self.check_secret_grants {
                    let install = &params["stamp"]["attributes"]["flow_install_id"];
                    let approved = self.answers.lock().unwrap().iter().any(|answer| {
                        answer["flow_install"]["flow_identity"]["install_id"] == *install
                            && answer["answered_choice_id"] == "approve"
                    });
                    let matches = self.vault.lock().unwrap().iter().any(|request| {
                        request["flow"]["install_id"] == *install
                            && request["name"] == params["name"]
                    });
                    let revoked = self
                        .revokes
                        .lock()
                        .unwrap()
                        .iter()
                        .any(|request| request["flow_install_id"] == *install);
                    self.secret_uses.lock().unwrap().push(params.clone());
                    return if approved && matches && !revoked {
                        Ok(json!({"status":"released"}))
                    } else {
                        Err(WireError::Refused {
                            code: "fixture_grant_missing".into(),
                            message: "fixture".into(),
                        })
                    };
                }
                self.secret_uses.lock().unwrap().push(params);
                // Stop after observing the attested vault request; the test
                // needs neither a live credential nor an external HTTP call.
                Err(WireError::Refused {
                    code: "fixture_vault_refusal".into(),
                    message: "fixture".into(),
                })
            }
            ("claustrum", "secret.revoke_flow_grants") => {
                assert_not_in_store_write();
                self.revokes.lock().unwrap().push(params);
                Ok(json!({"status":"revoked","grants":1}))
            }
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
                let cut = self.vault_cut_on.is_none_or(|name| params["name"] == name);
                if cut && consume(&self.vault_never_sent) {
                    return Err(WireError::NeverSent("no route to the vault".into()));
                }
                self.vault.lock().unwrap().push(params.clone());
                if cut && consume(&self.vault_lose_reply) {
                    return Err(WireError::TimedOut("no reply from the vault".into()));
                }
                if let Some(sample) = &self.entry_filing {
                    return Ok(sample.vault_reply(&params["flow"]));
                }
                if params["provider"] == "openai" {
                    if let Some(code) = self.provider_refusal {
                        return Ok(json!({"error":{"code":code,"class":"permanent"}}));
                    }
                    let request_id = format!("vault-provider-{id}");
                    let mut statement = json!({
                        "v":"ck-secret-flow-connect-statement/v1",
                        "connect":{"connect_ref":params["connect_ref"],"provider":"openai","name":"openai"},
                        "flow":params["flow"],"request_id":request_id,
                        "member_id":"fed-computer:00000000000000000000000000000011",
                        "durations":["version"],"request_expires_at_ms":120000,
                        "use":{"host":"api.openai.com","location":"authorization_bearer","methods":["GET"],"path_prefix":"/apps"},
                    });
                    if self.fleet_install_status {
                        statement["v"] = json!("ck-secret-flow-connect-statement/v2");
                        statement["mode"] = json!("fleet");
                    }
                    return Ok(json!({"status":"approval_required","request_id":request_id,
                        "statement_b64url":base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(statement.to_string()),"expires_at_ms":self.expires_at_ms.load(Ordering::Acquire)}));
                }
                if self.refuse
                    || self
                        .refuse_version
                        .is_some_and(|version| params["flow"]["version"] == version)
                {
                    return Err(WireError::Refused {
                        code: "secret_vault_choice_required".into(),
                        message: "choose a credential".into(),
                    });
                }
                let request_id = if self.split_vaults || self.vault_cut_on.is_some() {
                    format!("vault-{}", params["name"].as_str().unwrap())
                } else {
                    "vault-1".into()
                };
                let mut statement = json!({"v":"ck-secret-flow-statement/v1","flow":params["flow"],"request_id":request_id});
                if self.split_vaults {
                    statement["member_id"] = json!(if params["name"] == "second-key" {
                        "vault-b"
                    } else {
                        "vault-a"
                    });
                }
                let statement =
                    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(statement.to_string());
                Ok(
                    json!({"status":"approval_required","request_id":request_id,"statement_b64url":statement,"expires_at_ms":self.expires_at_ms.load(Ordering::Acquire)}),
                )
            }
            ("cingulate", "consent.request") => {
                assert_not_in_store_write();
                let number = {
                    let mut requests = self.requests.lock().unwrap();
                    requests.push(params);
                    requests.len()
                };
                let before_reply = self.before_reply.lock().unwrap().take();
                if let Some(before_reply) = before_reply {
                    before_reply();
                }
                if consume(&self.never_sent) {
                    return Err(WireError::NeverSent(
                        "transport did not send the card".into(),
                    ));
                }
                if consume(&self.lose_reply) {
                    return Err(WireError::TimedOut("no reply to the card".into()));
                }
                if consume(&self.refuse_card) {
                    return Err(WireError::Refused {
                        code: "fixture_refusal".into(),
                        message: "card refused".into(),
                    });
                }
                Ok(json!({"elicitation_id":format!("card-{number}")}))
            }
            ("cingulate", "consent.answers") => {
                self.answer_reads.fetch_add(1, Ordering::Relaxed);
                let since = params["since"].as_u64().unwrap() as usize;
                let answers = self.answers.lock().unwrap();
                let unread = &answers[since.min(answers.len())..];
                Ok(json!({"records":unread,"cursor":answers.len()}))
            }
            ("cingulate", "consent.ack") => Ok(json!({"ok":true})),
            ("cingulate", "consent.get") => {
                assert_not_in_store_write();
                let id = params["elicitation_id"].as_str().unwrap();
                if self.gone.lock().unwrap().contains(&id) {
                    return Err(WireError::Refused {
                        code: "elicitation_not_owner".into(),
                        message: "this requester has no such card".into(),
                    });
                }
                Ok(json!({"elicitation_id":id,"state":"pending"}))
            }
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
    refusals: AtomicUsize,
    grants: Mutex<std::collections::BTreeSet<String>>,
}

impl basal_host::Host for RevokeHost {
    fn secret_revoke(&self, params: Value) -> Result<Value, WireError> {
        assert_not_in_store_write();
        self.calls.lock().unwrap().push(params.clone());
        if consume(&self.refusals) {
            return Err(WireError::Refused {
                code: "fixture_permanent".into(),
                message: "revoke refused".into(),
            });
        }
        let removed = self
            .grants
            .lock()
            .unwrap()
            .remove(params["flow_install_id"].as_str().unwrap());
        Ok(json!({"status":"revoked","grants":u8::from(removed)}))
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

/// The one attempt that is still open.
fn open_card(module: &Module) -> String {
    module
        .rt
        .store()
        .read(|c| {
            let open = c
                .prepare("SELECT card_id FROM catalog_copy_cards WHERE state='pending'")?
                .query_map([], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert_eq!(open.len(), 1, "{open:?}");
            Ok(open[0].clone())
        })
        .unwrap()
}

/// The state and card id last announced to Agent Coordination.
fn announced(module: &Module) -> (String, Option<String>) {
    module
        .rt
        .store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT json_extract(event_state,'$.state'),json_extract(event_state,'$.card_id')
                 FROM catalog_copies",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?)
        })
        .unwrap()
}

fn count(module: &Module, table: &str) -> i64 {
    module
        .rt
        .store()
        .read(|c| Ok(c.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))?))
        .unwrap()
}

fn install_with_stored_secret(f: &Fixture) {
    install_secret_script(f, "return 1;");
}

fn install_secret_script(f: &Fixture, script: &str) {
    let manifest = manifest(1);
    install(f, manifest.clone(), script);
    bind_stored_secret(f, manifest, script);
}

fn stored_secret_manifest(mut manifest: Value) -> Value {
    // Published manifests cannot name vault entries. Seed an already bound
    // declaration to exercise the real vault path without relaxing intake.
    manifest["id"] = json!(ID);
    manifest["net"] = json!({"fetch":[{"host":"api.example.com"}]});
    manifest["secrets"] = json!([{"name":"example-key","target":{"scheme":"https","host":"api.example.com","path":"/data"},"methods":["GET"]}]);
    manifest
}

fn bind_stored_secret(f: &Fixture, manifest: Value, script: &str) {
    bind_manifest(f, stored_secret_manifest(manifest), script);
}

fn bind_manifest(f: &Fixture, manifest: Value, script: &str) {
    let stored = manifest.to_string();
    let hash = basal_core::ids::code_hash(script, &stored);
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute(
                "UPDATE catalog_installs SET manifest=?2,code_hash=?3 WHERE package=?1 AND installed=1",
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

pub(super) fn bound_manifest(version: u32) -> Value {
    let mut m = super::manifest(version);
    m["audience"] = json!({"kind":"agent","id":"$self"});
    m["board"] = json!([{"agent":"$audience","title":"My work"}]);
    m["sinks"] = json!([{"agent":"$audience","digest_max":"wake"}]);
    if version > 1 {
        m["changes"] = json!("Change how the agent's digest is written.");
    }
    m
}

fn defaulted_cron_manifest(version: u32) -> Value {
    let mut m = bound_manifest(version);
    m["trigger"]["schedule"] = json!({"cron":"$params.at","tz":"$params.zone"});
    m["params"] = json!({"at":{"type":"cron","max_per_day":1,"default":"0 9 * * 1-5"},
        "zone":{"type":"tz","default":"local"}});
    m["template"] = json!({"max_per_agent":1,"max_lifetime":"1d"});
    m
}

#[test]
fn catalog_ensure_template_defaults_records_copy_and_runs_at_bound_cron() {
    use basal_core::schedule::spec::with_system_zone_for_test;

    let f = Fixture::new();
    install(&f, defaulted_cron_manifest(1), "return 1;");
    let reply_vector = "ensure-template-defaults.json";
    let event_vector = "flow-copy-changed-template-defaults.json";
    let ensured = with_system_zone_for_test(Some("America/New_York"), || {
        ensure_sample(&f, reply_vector, 1)
    })
    .unwrap();
    let flow = ensured["flow_id"].as_str().unwrap();
    let expected = json!({"at":"0 9 * * 1-5","zone":"America/New_York"});
    assert_eq!(ensured["params"], expected);
    assert_eq!(ensured["approval"], json!({"kind":"catalog_install"}));
    assert_eq!(flow, basal_core::packages::instance_id(ID, AGENT));
    assert_eq!(count(&f.module, "catalog_copy_cards"), 0);
    assert_eq!(count(&f.module, "template_instances"), 0);
    catalog_install_serving(&f.module, flow, 1);
    next_copy_event(
        &f.module,
        json!({"flow_id":flow,"package":ID,"agent_id":AGENT,"state":"ensured","version":1,"seq":ensured["seq"]}),
        Some(event_vector),
    );
    if std::env::var_os("BASAL_RECORD_CATALOG_VECTORS").is_none() {
        vector_checksum(flow_vector_directory(reply_vector), reply_vector);
        vector_checksum(flow_vector_directory(event_vector), event_vector);
    }
    with_system_zone_for_test(Some("Asia/Tokyo"), || {
        assert_eq!(ensure(&f.module, ensure_params(1)).unwrap(), ensured);
        assert_eq!(
            ensure(&f.module, ensure_params(2)).unwrap()["params"],
            expected
        );
    });
    assert!(copy_bus_events(&f.module).is_empty());

    let scheduler = f.module.rt.scheduler().unwrap();
    let at = |text: &str| text.parse::<jiff::Timestamp>().unwrap();
    assert!(
        scheduler
            .tick_at(at("1970-01-01T13:59:59Z"))
            .unwrap()
            .new_runs()
            .is_empty()
    );
    assert_eq!(
        scheduler
            .tick_at(at("1970-01-01T14:00:00Z"))
            .unwrap()
            .new_runs()
            .len(),
        1
    );
}

/// A catalog copy keeps its ensured values in `catalog_copies`, not in
/// `template_instances`. Event admission must read them there: before, every
/// notice failed this copy with `event.corrupt` and never admitted a run.
#[test]
fn catalog_template_copy_runs_its_schedule_and_admits_its_events() {
    use basal_core::schedule::spec::with_system_zone_for_test;

    let f = Fixture::new();
    f.catalog.mock.set_event(
        "plexus",
        "pull_request_review",
        1,
        basal_host::EventDecl {
            headers: vec!["repo".into()],
            origin: basal_host::EventOrigin::External,
            body: basal_host::EventBody::Inline,
        },
    );
    let mut m = defaulted_cron_manifest(1);
    m["trigger"]["events"] = json!([{"module":"plexus","name":"pull_request_review","version":1}]);
    install(&f, m, "return 1;");
    // Running the scheduled fire needs real workers and a published flow scope.
    let peer = Arc::new(CardPeer::new(&f.entorhinal.db));
    let consent = Arc::new(CoreConsent::new(peer.clone()));
    let f = reopen(f, consent, Arc::new(RevokeHost::default()), true);
    let authority: Arc<dyn Transport> = peer.clone();
    f.module.rt.start_flow_scope_authority(&authority);
    let mut publisher = basal_core::flow_scope::ScopePublisher::default();
    let ensured = with_system_zone_for_test(Some("America/New_York"), || {
        ensure(&f.module, ensure_params(1))
    })
    .unwrap();
    assert_eq!(ensured["approval"], json!({"kind":"catalog_install"}));
    assert_eq!(count(&f.module, "template_instances"), 0);
    assert!(!publisher.reconcile(&f.module.rt, peer.as_ref()));
    let flow = ensured["flow_id"].as_str().unwrap();

    let at = |text: &str| text.parse::<jiff::Timestamp>().unwrap();
    let scheduled: Vec<String> = f
        .module
        .rt
        .scheduler()
        .unwrap()
        .tick_at(at("1970-01-01T14:00:00Z"))
        .unwrap()
        .new_runs()
        .into_iter()
        .map(str::to_owned)
        .collect();
    assert_eq!(scheduled.len(), 1);
    // The engine starts a run only once the runtime clock reaches its fire.
    f.module
        .rt
        .config()
        .clock
        .set(at("1970-01-01T14:00:00Z").as_millisecond());
    f.module.engine.run_until_idle(50).unwrap();
    let run = f.module.rt.run(&scheduled[0]).unwrap();
    // Activation binds the schedule's placeholders from the run's frozen
    // values, so success also shows admission froze the copy's values.
    assert_eq!(run.result.as_deref(), Some("1"), "{run:?}");

    let first_approved: i64 = f
        .module
        .rt
        .store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT first_approved_at FROM flows WHERE flow_id=?1",
                [flow],
                |r| r.get(0),
            )?)
        })
        .unwrap();
    let notice = |subject: &str, key: char| basal_core::events::Notice {
        subject: subject.into(),
        event_key: key.to_string().repeat(64),
        digest: "0".repeat(64),
        headers: [("repo".to_owned(), "owner/repo".to_owned())].into(),
        published_at_ms: first_approved,
    };
    let unrelated = f
        .module
        .rt
        .admit_events(&[notice("ck.account.event.subc.activity.v1", 'a')])
        .unwrap();
    assert_eq!(unrelated.matched, 0);
    let subscribed = f
        .module
        .rt
        .admit_events(&[notice(
            "ck.account.event.plexus.pull_request_review.v1",
            'b',
        )])
        .unwrap();
    assert_eq!((subscribed.matched, subscribed.admitted), (1, 1));
    assert_eq!(
        f.module
            .rt
            .store()
            .read(|c| Ok(c.query_row(
                "SELECT COUNT(*) FROM audit WHERE action='event.corrupt'",
                [],
                |r| r.get::<_, i64>(0),
            )?))
            .unwrap(),
        0
    );
    assert!(
        f.module
            .rt
            .has_enabled_event_subscription("plexus", "pull_request_review")
            .unwrap()
    );
}

#[test]
fn catalog_ensure_template_defaults_refuses_missing_defaults() {
    let f = Fixture::new();
    let mut m = defaulted_cron_manifest(1);
    m["params"]["zone"]
        .as_object_mut()
        .unwrap()
        .remove("default");
    install(&f, m, "return 1;");
    assert_eq!(
        ensure(&f.module, ensure_params(1)).unwrap_err().code,
        "package_has_params"
    );
    assert_eq!(count(&f.module, "catalog_copy_cards"), 0);
}

#[test]
fn catalog_ensure_template_defaults_keep_first_use_cards_for_uncovered_grants() {
    use basal_core::schedule::spec::with_system_zone_for_test;

    let f = Fixture::new();
    let mut m = defaulted_cron_manifest(1);
    m["net"] = json!({"fetch":[{"host":"api.example.com"}]});
    install(&f, m, "return 1;");
    let peer = Arc::new(CardPeer::new(&f.entorhinal.db));
    let consent = Arc::new(CoreConsent::new(peer.clone()));
    let f = reopen(f, consent.clone(), Arc::new(MockHost::new()), false);

    let pending = ensure(&f.module, ensure_params(1)).unwrap();
    assert_eq!(pending["state"], "pending");
    filed(&f.module, &pending);
    peer.answer(1, Some("approve"));
    with_system_zone_for_test(Some("Europe/Madrid"), || consent.poll_once().unwrap());

    let ensured = ensure(&f.module, ensure_params(2)).unwrap();
    assert_eq!(ensured["flow_id"], pending["flow_id"]);
    assert_eq!(ensured["state"], "ensured");
    assert_eq!(ensured["params"]["zone"], "Europe/Madrid");
    assert!(ensured.get("approval").is_none());
}

fn instantiate_defaulted_catalog_template(f: &Fixture) -> OpResult {
    f.module.handle(
        &Caller::Core,
        "flow.instantiate",
        json!({"template":NAME,"agent_id":AGENT,"expires_in":"1h"}),
    )
}

#[test]
fn catalog_ensure_template_defaults_count_toward_later_instance_limits() {
    use basal_core::schedule::spec::with_system_zone_for_test;

    let f = Fixture::new();
    install(&f, defaulted_cron_manifest(1), "return 1;");
    with_system_zone_for_test(Some("Europe/Madrid"), || {
        ensure(&f.module, ensure_params(1)).unwrap();
        let error = instantiate_defaulted_catalog_template(&f).unwrap_err();
        assert_eq!(error.code, "instance_limit_reached");
        assert_eq!(error.detail.unwrap(), json!({"limit":1,"scope":"agent"}));
    });
}

fn set_own_copy(f: &Fixture, at: &str) -> OpResult {
    f.module.handle(
        &agent_caller(AGENT),
        "flow.instantiate",
        json!({"template":NAME,"params":{"at":at,"zone":"Europe/Madrid"},"expires_in":"1h"}),
    )
}

#[test]
fn an_agent_sets_its_catalog_copy_and_the_persona_keeps_the_values() {
    let f = Fixture::new();
    install(&f, defaulted_cron_manifest(1), "return 1;");
    let made = ensure(&f.module, ensure_params(1)).unwrap();
    let set = set_own_copy(&f, "30 7 * * 6").unwrap();
    assert_eq!(set["flow_id"], made["flow_id"]);
    assert_eq!(set["template"], ID);
    assert_eq!(set["new"], false);
    assert_eq!(count(&f.module, "template_instances"), 0);
    assert_eq!(count(&f.module, "catalog_copy_cards"), 0);
    for generation in [1, 2] {
        assert_eq!(
            ensure(&f.module, ensure_params(generation)).unwrap()["params"],
            set["params"]
        );
    }
    // The persona is switched off and on, and then its package is updated.
    turn_off(&f.module, 3).unwrap();
    let back = ensure(&f.module, ensure_params(4)).unwrap();
    assert_eq!(back["params"], set["params"]);
    f.generation(
        2,
        vec![f.version(NAME, "2.0.0", defaulted_cron_manifest(2), "return 1;")],
    );
    f.apply().unwrap();
    let updated = ensure(&f.module, ensure_params(5)).unwrap();
    assert_eq!(updated["version"], 2);
    assert_eq!(updated["params"], set["params"]);
}

#[test]
fn a_copy_that_waits_for_its_approval_takes_no_values_and_gets_no_second_one() {
    let f = Fixture::new();
    let mut m = defaulted_cron_manifest(1);
    m["net"] = json!({"fetch":[{"host":"api.example.com"}]});
    install(&f, m, "return 1;");
    let pending = ensure(&f.module, ensure_params(1)).unwrap();
    assert_eq!(pending["state"], "pending");
    let error = set_own_copy(&f, "30 7 * * 6").unwrap_err();
    assert_eq!(error.code, "instance_limit_reached");
    assert!(error.message.contains("doesn't run yet"), "{error:?}");
    assert_eq!(count(&f.module, "template_instances"), 0);
    assert_eq!(count(&f.module, "flows"), 0);
}

#[test]
fn catalog_ensure_template_defaults_share_package_use_with_direct_instances() {
    use basal_core::schedule::spec::with_system_zone_for_test;

    let f = Fixture::new();
    let mut m = defaulted_cron_manifest(1);
    m["template"]["max_per_agent"] = json!(2);
    install(&f, m, "return 1;");
    with_system_zone_for_test(Some("Europe/Madrid"), || {
        let direct = instantiate_defaulted_catalog_template(&f).unwrap();
        let id = direct["flow_id"].as_str().unwrap();
        let ensured = ensure(&f.module, ensure_params(1)).unwrap();
        assert_ne!(ensured["flow_id"], direct["flow_id"]);
        let clears = || {
            f.module
                .rt
                .store()
                .read(|c| {
                    Ok(c.query_row(
                        "SELECT count(*) FROM catalog_use_calls WHERE call='clear'",
                        [],
                        |r| r.get::<_, i64>(0),
                    )?)
                })
                .unwrap()
        };
        f.module.rt.end_instance(id).unwrap();
        assert_eq!(clears(), 0, "the persona still uses the package");

        assert_eq!(
            instantiate_defaulted_catalog_template(&f).unwrap()["flow_id"],
            id
        );
        turn_off(&f.module, 2).unwrap();
        assert_eq!(clears(), 0, "the direct instance still uses the package");

        f.module.rt.end_instance(id).unwrap();
        assert_eq!(clears(), 1, "the last copy cleared its use");
    });
}

#[test]
fn catalog_ensure_template_defaults_rebinds_only_after_incompatible_update() {
    use basal_core::schedule::spec::with_system_zone_for_test;

    let f = Fixture::new();
    install(&f, defaulted_cron_manifest(1), "return 1;");
    let first = with_system_zone_for_test(Some("America/New_York"), || {
        ensure(&f.module, ensure_params(1))
    })
    .unwrap();
    with_system_zone_for_test(Some("Asia/Tokyo"), || {
        for (version, zone) in [(2, "America/New_York"), (3, "Asia/Tokyo")] {
            let mut m = defaulted_cron_manifest(version);
            if version == 3 {
                m["params"]["zone"]["values"] = json!(["Asia/Tokyo"]);
            }
            f.generation(
                i64::from(version),
                vec![f.version(NAME, &format!("{version}.0.0"), m, "return 1;")],
            );
            f.apply().unwrap();
            let next = ensure(&f.module, ensure_params(i64::from(version))).unwrap();
            assert_eq!(next["version"], version);
            assert_eq!(next["flow_id"], first["flow_id"]);
            assert_eq!(next["params"]["zone"], zone);
        }
    });
}

#[test]
fn catalog_install_approval_ensures_own_board_and_digest_without_card() {
    let f = Fixture::new();
    install(&f, bound_manifest(1), "return 1;");
    let ensured = ensure(&f.module, ensure_params(1)).unwrap();
    assert_eq!(ensured["state"], "ensured");
    assert_eq!(ensured["approval"], json!({"kind":"catalog_install"}));
    assert_eq!(ensure(&f.module, ensure_params(1)).unwrap(), ensured);
    assert_eq!(
        ensure(&f.module, ensure_params(2)).unwrap()["approval"],
        ensured["approval"]
    );
    let flow = ensured["flow_id"].as_str().unwrap();
    assert_eq!(count(&f.module, "catalog_copy_cards"), 0);
    let install_id = catalog_install_serving(&f.module, flow, 1);
    assert!(basal_core::packages::valid_catalog_install_id(&install_id));
    let peer = Arc::new(CardPeer::new(&f.entorhinal.db));
    let authority: Arc<dyn Transport> = peer.clone();
    f.module.rt.start_flow_scope_authority(&authority);
    let mut publisher = basal_core::flow_scope::ScopePublisher::default();
    assert!(!publisher.reconcile(&f.module.rt, peer.as_ref()));
    let scope = peer.scopes.lock().unwrap()[0].clone();
    assert_eq!(scope.attributes.flow_id.as_deref(), Some(flow));
    assert_eq!(scope.attributes.agent_id.as_deref(), Some(AGENT));
    next_copy_event(
        &f.module,
        json!({"flow_id":flow,"package":ID,"agent_id":AGENT,
        "state":"ensured","version":1,"seq":ensured["seq"]}),
        None,
    );
    assert_eq!(count(&f.module, "catalog_use_calls"), 1);
    assert!(
        turn_off(&f.module, 3).unwrap()["removed"]
            .as_bool()
            .unwrap()
    );
    f.module
        .rt
        .store()
        .read(|c| {
            assert!(c.query_row(
                "SELECT approved_via IS NULL FROM catalog_copies WHERE flow_id=?1",
                [flow],
                |r| r.get::<_, bool>(0)
            )?);
            Ok(())
        })
        .unwrap();
}

fn catalog_install_serving(module: &Module, flow: &str, version: u32) -> String {
    module.rt.store().read(|c| {
        let (serving, version_matches, approved_without_card): (String, bool, bool) = c.query_row(
            "SELECT c.serving_install_id, c.version=?2 AND f.approved_version=?2 AND s.version=?2,
             c.approved_via='catalog_install' AND c.approved_card_id IS NULL AND NOT c.serving_had_statements
             FROM catalog_copies c JOIN flows f USING(flow_id) JOIN schedules s USING(flow_id)
             WHERE c.flow_id=?1 AND c.intent='on' AND NOT f.removed AND s.state='active'",
            rusqlite::params![flow, version], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?;
        assert!(version_matches);
        assert!(approved_without_card);
        Ok(serving)
    }).unwrap()
}

#[test]
fn catalog_install_approval_keeps_cards_for_net_secrets_and_other_audiences() {
    for (field, value) in [
        ("net", json!({"fetch":[{"host":"api.example.com"}]})),
        (
            "secrets",
            json!([{"name":"example-key","target":{"scheme":"https","host":"api.example.com","path":"/data"},"methods":["GET"]}]),
        ),
        ("audience", json!({"kind":"agent","id":AGENT})),
    ] {
        let f = Fixture::new();
        let mut m = bound_manifest(1);
        if field == "secrets" {
            // A stored vault grant isolates the secrets check from the net bound.
            install(&f, m.clone(), "return 1;");
            m["id"] = json!(ID);
            m[field] = value;
            bind_manifest(&f, m, "return 1;");
        } else {
            m[field] = value;
            install(&f, m, "return 1;");
        }
        // Without a configured vault, the background card worker treats
        // preparation as uncertain and replaces the reservation. Count
        // attempts only after the worker has filed the card successfully.
        let peer = Arc::new(CardPeer::new(&f.entorhinal.db));
        let consent = Arc::new(CoreConsent::new(peer.clone()));
        let f = reopen(f, consent, Arc::new(RevokeHost::default()), false);
        let pending = ensure(&f.module, ensure_params(1)).unwrap();
        assert_eq!(pending["state"], "pending", "{field}");
        assert!(pending["approval"].is_null(), "{field}");
        filed(&f.module, &pending);
        assert_eq!(peer.requests.lock().unwrap().len(), 1, "{field}");
        assert_eq!(count(&f.module, "catalog_copy_cards"), 1, "{field}");
    }
    let f = Fixture::new();
    install(&f, bound_manifest(1), "return 1;");
    assert_eq!(
        ensure(&f.module, ensure_params(1)).unwrap()["state"],
        "ensured"
    );
}

#[test]
fn a_copy_that_changes_something_in_another_module_needs_its_own_card() {
    for (op, covered) in [("echo", true), ("post", false)] {
        let f = Fixture::new();
        let mut m = bound_manifest(1);
        m["ops"] = json!([{"module":"mock","op":op}]);
        install(&f, m, "return 1;");
        if !covered {
            let refusal = ensure(&f.module, require_covered_params(1)).unwrap_err();
            assert_eq!(refusal.code, "catalog_copy_not_covered");
            assert_eq!(refusal.detail.unwrap()["reason"], "bound");
        }
        let reply = ensure(&f.module, ensure_params(1)).unwrap();
        assert_eq!(
            reply["state"],
            if covered { "ensured" } else { "pending" },
            "{op}"
        );
        assert_eq!(
            count(&f.module, "catalog_copy_cards"),
            i64::from(!covered),
            "{op}"
        );
    }
}

#[test]
fn catalog_install_approval_supersedes_a_pending_card_on_new_ensure() {
    let f = Fixture::new();
    let mut m = bound_manifest(1);
    m["audience"] = json!({"kind":"agent","id":AGENT});
    install(&f, m, "return 1;");
    let pending = ensure(&f.module, ensure_params(1)).unwrap();
    assert_eq!(pending["state"], "pending");
    let flow = pending["flow_id"].as_str().unwrap();
    f.generation(
        2,
        vec![f.version(NAME, "2.0.0", bound_manifest(2), "return 2;")],
    );
    f.apply().unwrap();
    let next = ensure(&f.module, ensure_params(2)).unwrap();
    assert_eq!(next["approval"]["kind"], "catalog_install");
    catalog_install_serving(&f.module, flow, 2);
    f.module
        .rt
        .store()
        .read(|c| {
            let (attempts, superseded): (u32, u32) = c.query_row(
                "SELECT count(*),sum(state='superseded')
            FROM catalog_copy_cards WHERE flow_id=?1",
                [flow],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            assert_eq!((attempts, superseded), (2, 2));
            Ok(())
        })
        .unwrap();
}

#[test]
fn catalog_install_approval_records_real_handler_replies() {
    // A board-tidy package (own board, `$self` digest) ensures without a card.
    let f = Fixture::new();
    install(&f, bound_manifest(1), "return 1;");
    let ensured = ensure_sample(&f, "ensure-catalog-install.json", 1).unwrap();
    assert_eq!(ensured["state"], "ensured");
    assert_eq!(ensured["approval"], json!({"kind":"catalog_install"}));
    assert_eq!(ensured["version"], 1);
    let flow = ensured["flow_id"].as_str().unwrap().to_owned();
    assert_eq!(count(&f.module, "catalog_copy_cards"), 0);
    catalog_install_serving(&f.module, &flow, 1);
    next_copy_event(
        &f.module,
        json!({"flow_id":flow,"package":ID,"agent_id":AGENT,
        "state":"ensured","version":1,"seq":ensured["seq"]}),
        Some("flow-copy-changed-catalog-install.json"),
    );

    // A pending card is superseded once a newer bounded generation ensures.
    let f = Fixture::new();
    let mut m = bound_manifest(1);
    m["audience"] = json!({"kind":"agent","id":AGENT});
    install(&f, m, "return 1;");
    let pending = ensure(&f.module, ensure_params(1)).unwrap();
    assert_eq!(pending["state"], "pending");
    let flow = pending["flow_id"].as_str().unwrap().to_owned();
    let old = pending["card_id"].as_str().unwrap().to_owned();
    next_copy_event(
        &f.module,
        json!({"flow_id":flow,"package":ID,"agent_id":AGENT,
        "state":"pending","card_id":old,"seq":pending["seq"]}),
        None,
    );
    f.generation(
        2,
        vec![f.version(NAME, "2.0.0", bound_manifest(2), "return 2;")],
    );
    f.apply().unwrap();
    // Generation processing may already have reserved the replacement card and
    // emitted its pending event; publish any such events so only the ensured
    // event below remains.
    for event in copy_bus_events(&f.module) {
        f.module.rt.bus_event_published(&event).unwrap();
    }
    let replaced = ensure_sample(&f, "ensure-catalog-install-replaced-pending.json", 2).unwrap();
    assert_eq!(replaced["state"], "ensured");
    assert_eq!(replaced["approval"], json!({"kind":"catalog_install"}));
    assert_eq!(replaced["version"], 2);
    assert_eq!(read_state(&f.module, &old).0, "superseded");
    catalog_install_serving(&f.module, &flow, 2);
    next_copy_event(
        &f.module,
        json!({"flow_id":flow,"package":ID,"agent_id":AGENT,
        "state":"ensured","version":2,"seq":replaced["seq"]}),
        Some("flow-copy-changed-catalog-install-replaced-pending.json"),
    );

    // The same package with one net host stays on the card path.
    let f = Fixture::new();
    let mut m = bound_manifest(1);
    m["net"] = json!({"fetch":[{"host":"api.example.com"}]});
    install(&f, m, "return 1;");
    let pending = ensure_sample(&f, "ensure-out-of-bound-pending.json", 1).unwrap();
    assert_eq!(pending["state"], "pending");
    assert!(pending["approval"].is_null());
    let card = pending["card_id"].as_str().unwrap().to_owned();
    assert_eq!(read_state(&f.module, &card).0, "pending");
    assert_eq!(count(&f.module, "catalog_copy_cards"), 1);
}

fn require_covered_params(generation: i64) -> Value {
    let mut params = ensure_params(generation);
    params["require_covered"] = json!(true);
    params
}

fn require_covered_sample(f: &Fixture, name: &str) -> OpResult {
    let result = ensure_sample_with_params(f, name, require_covered_params(1));
    if std::env::var_os("BASAL_RECORD_CATALOG_VECTORS").is_none() {
        vector_checksum(flow_vector_directory(name), name);
    }
    result
}

/// The number of a test's nth copy event while the fixture clock stands still.
pub(super) fn event_number(nth: i64) -> i64 {
    FIXTURE_START_MS + nth - 1
}

fn copy_row_counts(module: &Module) -> [i64; 5] {
    module
        .rt
        .store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT (SELECT count(*) FROM catalog_copies),
                    (SELECT count(*) FROM catalog_copy_cards),
                    (SELECT count(*) FROM catalog_ensure_generations),
                    (SELECT count(*) FROM outbox WHERE kind='flow_copy_changed.v1'),
                    (SELECT count(*) FROM catalog_use_calls)",
                [],
                |r| Ok([r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?]),
            )?)
        })
        .unwrap()
}

#[test]
fn catalog_require_covered_serves_and_replays_without_a_card() {
    let f = Fixture::new();
    install(&f, bound_manifest(1), "return 1;");
    let ensured = require_covered_sample(&f, "ensure-require-covered.json").unwrap();
    let flow = basal_core::packages::instance_id(ID, AGENT);
    assert_eq!(
        ensured,
        json!({"state":"ensured","approval":{"kind":"catalog_install"},
               "flow_id":flow,"version":1,"generation":1,"seq":event_number(1)})
    );
    catalog_install_serving(&f.module, &flow, 1);
    assert_eq!(copy_row_counts(&f.module), [1, 0, 1, 1, 1]);
    let repeat = require_covered_sample(&f, "ensure-require-covered-repeat.json").unwrap();
    assert_eq!(repeat.to_string(), ensured.to_string());
    assert_eq!(copy_row_counts(&f.module), [1, 0, 1, 1, 1]);
}

fn missing_template_defaults() -> Value {
    let mut m = defaulted_cron_manifest(1);
    m["params"]["zone"]
        .as_object_mut()
        .unwrap()
        .remove("default");
    m
}

fn seed_connect_ref(f: &Fixture) {
    // Isolate the connection check from secret declarations in the manifest.
    f.module
        .rt
        .store()
        .write(|tx| {
            let rows = tx.execute(
                "UPDATE catalog_installs SET connect_refs=json_quote('fixture-ref') WHERE package=?1",
                [ID],
            )?;
            assert_eq!(rows, 1);
            Ok(())
        })
        .unwrap();
}

#[test]
fn catalog_require_covered_refuses_with_reasons_and_no_writes() {
    for reason in [
        "not_installed",
        "revoked",
        "secrets",
        "connect_ref",
        "bound",
        "template",
    ] {
        let f = Fixture::new();
        match reason {
            "not_installed" => {}
            "revoked" => {
                install(&f, missing_template_defaults(), "return 1;");
                f.module
                    .handle(
                        &Caller::Core,
                        "package.catalog_status",
                        json!({
                            "package":ID,"version":1,"state":"revoked","observed_at_ms":20001
                        }),
                    )
                    .unwrap();
                seed_connect_ref(&f);
            }
            "secrets" => {
                install_with_stored_secret(&f);
                seed_connect_ref(&f);
            }
            "connect_ref" | "bound" | "template" => {
                let mut m = missing_template_defaults();
                if reason != "template" {
                    m["net"] = json!({"fetch":[{"host":"api.example.com"}]});
                }
                install(&f, m, "return 1;");
                if reason == "connect_ref" {
                    seed_connect_ref(&f);
                }
            }
            _ => unreachable!(),
        }
        assert_eq!(copy_row_counts(&f.module), [0; 5], "{reason} setup");
        let sample = format!("ensure-require-covered-refused-{reason}.json");
        let refusal = ensure(&f.module, require_covered_params(1)).unwrap_err();
        assert_eq!(refusal.code, "catalog_copy_not_covered", "{reason}");
        let mut detail = json!({"reason":reason,"package":ID});
        if reason != "not_installed" {
            detail["version"] = json!(1);
        }
        assert_eq!(refusal.detail.as_ref(), Some(&detail));
        assert_eq!(require_covered_sample(&f, &sample).unwrap_err(), refusal);
        assert_eq!(copy_row_counts(&f.module), [0; 5], "{reason} refusal");
    }
}

#[test]
fn catalog_require_covered_leaves_pending_card_and_generation_intact() {
    let f = Fixture::new();
    let mut m = bound_manifest(1);
    m["net"] = json!({"fetch":[{"host":"api.example.com"}]});
    install(&f, m, "return 1;");
    assert_eq!(
        ensure(&f.module, require_covered_params(1))
            .unwrap_err()
            .code,
        "catalog_copy_not_covered"
    );
    assert_eq!(copy_row_counts(&f.module), [0; 5]);

    let pending = ensure(&f.module, ensure_params(1)).unwrap();
    assert_eq!(pending["state"], "pending");
    let card = filed(&f.module, &pending);
    let before = copy_row_counts(&f.module);
    let card_state = read_state(&f.module, card);
    assert_eq!(card_state.0, "pending");
    assert_eq!(
        ensure(&f.module, require_covered_params(1))
            .unwrap_err()
            .code,
        "generation_conflict"
    );
    let refusal = ensure(&f.module, require_covered_params(2)).unwrap_err();
    assert_eq!(refusal.code, "catalog_copy_not_covered");
    assert_eq!(
        refusal.detail,
        Some(json!({"reason":"bound","package":ID,"version":1}))
    );
    assert_eq!(read_state(&f.module, card), card_state);
    assert_eq!(copy_row_counts(&f.module), before);
    assert_eq!(ensure(&f.module, ensure_params(1)).unwrap(), pending);

    let mut flag_off = require_covered_params(1);
    flag_off["require_covered"] = json!(false);
    assert_eq!(ensure(&f.module, flag_off).unwrap(), pending);
    assert!(
        f.consent
            .decide(card, basal_host::consent::CardDecision::Approve, "operator")
    );
    let ensured = ensure(&f.module, require_covered_params(2)).unwrap();
    assert_eq!(
        ensured,
        json!({"state":"ensured","flow_id":pending["flow_id"],"version":1,"generation":2,"seq":event_number(2)})
    );
    assert_eq!(count(&f.module, "catalog_copy_cards"), 1);
}

#[test]
fn catalog_require_covered_preserves_resolved_params() {
    use basal_core::schedule::spec::with_system_zone_for_test;

    let f = Fixture::new();
    install(&f, defaulted_cron_manifest(1), "return 1;");
    let strict = with_system_zone_for_test(Some("Europe/Madrid"), || {
        ensure(&f.module, require_covered_params(1)).unwrap()
    });
    assert_eq!(
        strict["params"],
        json!({"at":"0 9 * * 1-5","zone":"Europe/Madrid"})
    );
    assert_eq!(strict["approval"], json!({"kind":"catalog_install"}));
    assert_eq!(ensure(&f.module, ensure_params(1)).unwrap(), strict);
    assert_eq!(count(&f.module, "catalog_copy_cards"), 0);
}

#[test]
fn catalog_require_covered_is_not_a_builtin_ensure_member() {
    let f = Fixture::new();
    let builtin = "ordinary-package";
    register(&f.module, builtin).unwrap();
    for mut params in [
        json!({"version":1,"require_covered":true}),
        json!({"require_covered":false}),
    ] {
        params["package"] = json!(builtin);
        params["agent_id"] = json!(AGENT);
        params["generation"] = json!(1);
        let refusal = ensure(&f.module, params).unwrap_err();
        assert_eq!(refusal.code, "invalid_request");
        assert!(refusal.message.contains("require_covered"));
    }
    assert_eq!(copy_row_counts(&f.module), [0; 5]);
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
        presence_verified: true,
    }
}

#[test]
fn catalog_copy_approval_without_verified_presence_leaves_copy_unapproved() {
    let f = Fixture::new();
    install(&f, manifest(1), "return 1;");
    let peer = Arc::new(CardPeer::new(&f.entorhinal.db));
    let consent = Arc::new(CoreConsent::new(peer.clone()));
    let f = reopen(f, consent.clone(), Arc::new(MockHost::new()), false);
    let pending = ensure(&f.module, ensure_params(1)).unwrap();
    let card = filed(&f.module, &pending).to_owned();
    let flow = pending["flow_id"].as_str().unwrap().to_owned();
    // The filer marks the stored request when the provider supports card
    // presence and the card carries no statements. Set the same mark here so
    // the test does not depend on the fixture peer advertising it.
    f.module
        .rt
        .store()
        .write(|tx| {
            let raw: String = tx.query_row(
                "SELECT request FROM catalog_copy_cards WHERE card_id=?1",
                [&card],
                |r| r.get(0),
            )?;
            let mut request: Value = serde_json::from_str(&raw).unwrap();
            request["require_presence"] = json!(true);
            tx.execute(
                "UPDATE catalog_copy_cards SET request=?2 WHERE card_id=?1",
                rusqlite::params![card, request.to_string()],
            )?;
            Ok(())
        })
        .unwrap();
    let serving = || {
        f.module
            .rt
            .store()
            .read(|c| {
                Ok(c.query_row(
                    "SELECT serving_install_id FROM catalog_copies WHERE flow_id=?1",
                    [&flow],
                    |r| r.get::<_, Option<String>>(0),
                )?)
            })
            .unwrap()
    };
    let unserving = serving();
    // An approval without the person's verified check leaves the copy alone:
    // the card stays pending and no serving version is recorded.
    peer.answer(1, Some("approve"));
    consent.poll_once().unwrap();
    assert_eq!(read_state(&f.module, &card).0, "pending");
    assert_eq!(count(&f.module, "flows"), 0);
    assert_eq!(serving(), unserving);
    // The same approval carrying the verified check approves the copy.
    peer.answer(1, Some("approve"));
    peer.answers.lock().unwrap().last_mut().unwrap()["presence"] = json!("verified");
    consent.poll_once().unwrap();
    assert_eq!(read_state(&f.module, &card).0, "approved");
}

fn reopen(
    f: Fixture,
    consent: Arc<dyn basal_host::Consent>,
    host: Arc<dyn basal_host::Host>,
    workers: bool,
) -> Fixture {
    let runtime = Config {
        catalog_secrets: f.module.rt.config().catalog_secrets,
        ..Fixture::config()
    };
    drop(f.module);
    let module = Fixture::open_configured(
        &f.entorhinal.db,
        f.catalog.clone(),
        f.entorhinal.clone(),
        consent,
        host,
        workers,
        (runtime, Arc::new(NoHooks)),
    );
    Fixture { module, ..f }
}

fn reserve_without_wake(module: &Module) -> Value {
    wait_for(|| module.catalog_filer_passes() == 1);
    module
        .rt
        .ensure_catalog_instance(PackageReconciler::Core, ID, AGENT, 1, Default::default())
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

fn turn_off(module: &Module, generation: i64) -> OpResult {
    module.handle(
        &Caller::Core,
        "flow.instance.remove",
        ensure_params(generation),
    )
}

#[test]
fn catalog_copy_turn_off_supersedes_first_use_without_a_flow() {
    let f = Fixture::new();
    install_with_stored_secret(&f);
    let peer = Arc::new(CardPeer::new(&f.entorhinal.db));
    let consent = Arc::new(CoreConsent::new(peer.clone()));
    let host = Arc::new(RevokeHost::default());
    let f = reopen(f, consent.clone(), host.clone(), false);
    let pending = ensure(&f.module, ensure_params(1)).unwrap();
    let card = filed(&f.module, &pending);
    let old = read_state(&f.module, card).1;

    assert_eq!(count(&f.module, "flows"), 0);
    assert_eq!(
        turn_off(&f.module, 1).unwrap_err().code,
        "generation_conflict"
    );
    let off = turn_off(&f.module, 2).unwrap();
    assert_eq!(turn_off(&f.module, 2).unwrap(), off);
    f.module
        .rt
        .store()
        .read(|c| {
            let announced: (String, i64) = c.query_row(
                "SELECT json_extract(event_state,'$.state'),event_seq FROM catalog_copies",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            assert_eq!(announced, ("not_installed".into(), event_number(2)));
            Ok(())
        })
        .unwrap();
    assert_eq!(
        ensure(&f.module, ensure_params(2)).unwrap_err().code,
        "generation_conflict"
    );
    assert_eq!(read_state(&f.module, card).0, "superseded");
    only_revokes(&f.module, &host, &[&old]);
    peer.answer(1, Some("approve"));
    consent.poll_once().unwrap();
    assert_eq!(count(&f.module, "flows"), 0);
    assert_eq!(count(&f.module, "catalog_use_calls"), 0);
    only_revokes(&f.module, &host, &[&old, &old]);

    let fresh = ensure(&f.module, ensure_params(3)).unwrap();
    let fresh = filed(&f.module, &fresh);
    assert_ne!(card, fresh);
    assert_ne!(old, read_state(&f.module, fresh).1);
    peer.answer(2, Some("approve"));
    consent.poll_once().unwrap();
    assert_eq!(
        ensure(&f.module, ensure_params(4)).unwrap()["state"],
        "ensured"
    );
    assert_eq!(count(&f.module, "catalog_use_calls"), 1);
    only_revokes(&f.module, &host, &[&old, &old]);
}

#[test]
fn a_card_confirmed_after_its_copy_was_turned_off_is_withdrawn() {
    let f = Fixture::new();
    install(&f, manifest(1), "return 1;");
    let peer = Arc::new(CardPeer::new(&f.entorhinal.db));
    let (arrived, sending) = std::sync::mpsc::channel();
    let (reply, replied) = std::sync::mpsc::channel::<()>();
    *peer.before_reply.lock().unwrap() = Some(Box::new(move || {
        arrived.send(()).unwrap();
        let _ = replied.recv_timeout(Duration::from_secs(5));
    }));
    let consent = Arc::new(CoreConsent::new(peer.clone()));
    let f = reopen(f, consent, Arc::new(MockHost::new()), false);
    let old = ensure(&f.module, ensure_params(1)).unwrap();
    let old = old["card_id"].as_str().unwrap();
    sending.recv_timeout(Duration::from_secs(5)).unwrap();
    turn_off(&f.module, 2).unwrap();
    let new = ensure(&f.module, ensure_params(3)).unwrap();
    assert!(f.module.rt.decision_withdrawals_on().unwrap().is_empty());

    reply.send(()).unwrap();
    let new = filed(&f.module, &new);
    assert_ne!(new, old);
    assert_eq!(
        f.module.rt.decision_withdrawals_on().unwrap(),
        [(
            basal_host::DecisionPath::Consent("cingulate".into()),
            "card-1".into()
        )]
    );
    assert_eq!(read_state(&f.module, old).0, "superseded");
    assert_eq!(open_card(&f.module), new);
}

#[test]
fn catalog_copy_turn_off_keeps_grant_and_values_until_same_version_reapproval() {
    let f = Fixture::new();
    install_secret_script(
        &f,
        "const n = (await kv.get('count')) ?? 0; await kv.set('count', n+1); return n+1;",
    );
    let peer = Arc::new(CardPeer::new(&f.entorhinal.db));
    let consent = Arc::new(CoreConsent::new(peer.clone()));
    let host = Arc::new(RevokeHost::default());
    let f = reopen(f, consent.clone(), host.clone(), true);
    let authority: Arc<dyn Transport> = peer.clone();
    f.module.rt.start_flow_scope_authority(&authority);
    let mut publisher = basal_core::flow_scope::ScopePublisher::default();
    let pending = ensure(&f.module, ensure_params(1)).unwrap();
    let flow = pending["flow_id"].as_str().unwrap();
    let card = filed(&f.module, &pending);
    let old = read_state(&f.module, card).1;
    peer.answer(1, Some("approve"));
    consent.poll_once().unwrap();
    assert!(!publisher.reconcile(&f.module.rt, peer.as_ref()));
    let run1 = admit(&f.module, flow, "before-turn-off");
    f.module.engine.run_until_idle(50).unwrap();
    assert_eq!(f.module.rt.run(&run1).unwrap().result.as_deref(), Some("1"));

    assert_eq!(turn_off(&f.module, 2).unwrap()["removed"], true);
    let fresh = ensure(&f.module, ensure_params(3)).unwrap();
    let fresh_card = filed(&f.module, &fresh);
    let new = read_state(&f.module, fresh_card).1;
    assert_ne!(old, new);
    only_revokes(&f.module, &host, &[]);
    f.module
        .rt
        .store()
        .read(|c| {
            let calls = c
                .prepare("SELECT call FROM catalog_use_calls ORDER BY use_rev")?
                .query_map([], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert_eq!(calls, ["set", "clear"]);
            let serving: String =
                c.query_row("SELECT serving_install_id FROM catalog_copies", [], |r| {
                    r.get(0)
                })?;
            assert_eq!(serving, old);
            Ok(())
        })
        .unwrap();

    peer.answer(2, Some("approve"));
    consent.poll_once().unwrap();
    only_revokes(&f.module, &host, &[&old]);
    assert!(!publisher.reconcile(&f.module.rt, peer.as_ref()));
    let run2 = admit(&f.module, flow, "after-turn-off");
    f.module.engine.run_until_idle(50).unwrap();
    assert_eq!(f.module.rt.run(&run2).unwrap().result.as_deref(), Some("2"));
    assert_eq!(pinned_install(&f.module, &run1), old);
    assert_eq!(pinned_install(&f.module, &run2), new);
    assert_eq!(count(&f.module, "catalog_use_calls"), 3);
}

fn admit(module: &Module, flow: &str, trigger: &str) -> String {
    let outcome = module
        .rt
        .admit_trigger(
            flow,
            trigger,
            basal_proto::JsonText::new("{}".to_owned()).unwrap(),
        )
        .unwrap();
    let basal_core::admission::Admission::Admitted { run_id } = outcome else {
        panic!("expected admission: {outcome:?}");
    };
    run_id
}

fn pinned_install(module: &Module, run: &str) -> String {
    module
        .rt
        .store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT install_id FROM catalog_run_installs WHERE run_id=?1",
                [run],
                |r| r.get(0),
            )?)
        })
        .unwrap()
}

#[test]
fn catalog_copy_old_run_uses_its_attested_grant_after_same_version_reapproval() {
    use basal_host::{
        core_host::CoreHost,
        routing::{ModuleOpsHost, RoutingHost},
        subc_catalog::SubcCatalog,
    };
    let f = Fixture::new();
    install_secret_script(
        &f,
        "return await net.fetch('https://api.example.com/data', {secret:'example-key'}).catch(error => error.data.code);",
    );
    let peer = Arc::new(CardPeer::new(&f.entorhinal.db));
    let consent = Arc::new(CoreConsent::new(peer.clone()));
    let describe_peer = peer.clone();
    let ops = Arc::new(
        ModuleOpsHost::new(peer.clone(), Arc::new(SubcCatalog::new(peer.clone())))
            .with_test_scope_describer(Box::new(move |owner, reference| {
                describe_peer.describe(owner, reference)
            })),
    );
    let host = Arc::new(RoutingHost::new(ops, Arc::new(CoreHost::new(peer.clone()))));
    let f = reopen(f, consent.clone(), host, true);
    let authority: Arc<dyn Transport> = peer.clone();
    f.module.rt.start_flow_scope_authority(&authority);
    let mut publisher = basal_core::flow_scope::ScopePublisher::default();
    let pending = ensure(&f.module, ensure_params(1)).unwrap();
    let flow = pending["flow_id"].as_str().unwrap();
    let card = filed(&f.module, &pending);
    let old = read_state(&f.module, card).1;
    peer.answer(1, Some("approve"));
    consent.poll_once().unwrap();
    assert!(!publisher.reconcile(&f.module.rt, peer.as_ref()));
    let old_ref = peer.scopes.lock().unwrap()[0].scope_ref.clone();
    let run1 = admit(&f.module, flow, "old-grant");
    assert_eq!(pinned_install(&f.module, &run1), old);

    // Keep the admitted run alive across the approval. Use an update attempt
    // at the same version: the ordinary turn-off path cancels admitted runs.
    let fresh = format!("{}a2", card.strip_suffix("a1").unwrap());
    let new = "install-fixture-replacement";
    f.module.rt.store().write(|tx| {
        tx.execute("UPDATE catalog_copies SET update_version=1 WHERE flow_id=?1", [flow])?;
        tx.execute("INSERT INTO catalog_copy_cards(flow_id,version,attempt,card_id,origin,code_hash,install_id,intent_seq,state,author,created_at)
            SELECT flow_id,version,2,?2,'update',code_hash,?3,intent_seq,'pending',author,created_at FROM catalog_copy_cards WHERE card_id=?1",
            rusqlite::params![card, fresh, new])?;
        Ok(())
    }).unwrap();
    f.module.wake_catalog_filer();
    wait_for(|| read_state(&f.module, &fresh).2);
    let answer = peer.answer(2, Some("approve"));
    consent.poll_once().unwrap();
    f.module.rt.drain_secret_revocations().unwrap();
    assert!(peer.revokes.lock().unwrap().is_empty());
    assert!(!publisher.reconcile(&f.module.rt, peer.as_ref()));
    assert_eq!(peer.scopes.lock().unwrap().len(), 2);
    assert!(peer.ends.lock().unwrap().is_empty());

    f.module.engine.run_until_idle(50).unwrap();
    assert_eq!(
        peer.secret_uses.lock().unwrap()[0]["stamp"]["attributes"]["flow_install_id"],
        old
    );
    let run2 = admit(&f.module, flow, "new-grant");
    assert_eq!(pinned_install(&f.module, &run2), new);
    f.module.rt.config().clock.advance(1_000);
    f.module.rt.drain_secret_revocations().unwrap();
    assert_eq!(
        *peer.revokes.lock().unwrap(),
        [json!({"flow_install_id":old})]
    );
    assert!(!publisher.reconcile(&f.module.rt, peer.as_ref()));
    assert_eq!(
        peer.ends
            .lock()
            .unwrap()
            .iter()
            .map(|end| end.scope_ref.as_str())
            .collect::<Vec<_>>(),
        [old_ref]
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
    f.module.rt.drain_secret_revocations().unwrap();
    assert_eq!(peer.revokes.lock().unwrap().len(), 1);
    f.module.engine.run_until_idle(50).unwrap();
    assert_eq!(
        peer.secret_uses.lock().unwrap()[1]["stamp"]["attributes"]["flow_install_id"],
        new
    );
}

#[test]
fn catalog_copy_spanning_vaults_refused_and_revoked() {
    let f = Fixture::new();
    install(&f, manifest(1), "return 1;");
    let mut stored = stored_secret_manifest(manifest(1));
    let mut second = stored["secrets"][0].clone();
    second["name"] = json!("second-key");
    stored["secrets"].as_array_mut().unwrap().push(second);
    bind_manifest(&f, stored, "return 1;");
    let peer = Arc::new(CardPeer {
        split_vaults: true,
        ..CardPeer::new(&f.entorhinal.db)
    });
    let consent = Arc::new(CoreConsent::new(peer.clone()));
    let revoker = Arc::new(RevokeHost::default());
    let f = reopen(f, consent, revoker.clone(), false);
    let pending = ensure(&f.module, ensure_params(1)).unwrap();
    let card = pending["card_id"].as_str().unwrap();
    wait_for(|| read_state(&f.module, card).0 == "refused");
    assert_eq!(
        ensure(&f.module, ensure_params(2)).unwrap_err().code,
        "secret_card_spans_vaults"
    );
    let calls = peer.vault.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert!(peer.requests.lock().unwrap().is_empty());
    let install_id = calls[0]["flow"]["install_id"].clone();
    drop(calls);
    f.module.rt.drain_secret_revocations().unwrap();
    assert_eq!(
        revoker.calls.lock().unwrap()[0]["flow_install_id"],
        install_id
    );
}

#[test]
fn catalog_copy_card_is_filed_after_a_moment_without_the_vault() {
    let f = Fixture::new();
    install_with_stored_secret(&f);
    let peer = Arc::new(CardPeer::new(&f.entorhinal.db));
    peer.vault_never_sent.store(1, Ordering::Release);
    let consent = Arc::new(CoreConsent::new(peer.clone()));
    let host = Arc::new(RevokeHost::default());
    let f = reopen(f, consent, host.clone(), false);
    let pending = ensure(&f.module, ensure_params(1)).unwrap();
    filed(&f.module, &pending);
    assert_eq!(
        count(&f.module, "catalog_copy_cards"),
        1,
        "the same attempt"
    );
    assert_eq!(peer.vault.lock().unwrap().len(), 1);
    assert_eq!(peer.requests.lock().unwrap().len(), 1);
    only_revokes(&f.module, &host, &[]);
}

#[test]
fn catalog_copy_gets_a_new_card_when_nobody_knows_what_the_vault_prepared() {
    let f = Fixture::new();
    install_with_stored_secret(&f);
    let peer = Arc::new(CardPeer::new(&f.entorhinal.db));
    peer.vault_lose_reply.store(1, Ordering::Release);
    let consent = Arc::new(CoreConsent::new(peer.clone()));
    let host = Arc::new(RevokeHost::default());
    let f = reopen(f, consent, host.clone(), false);
    let pending = ensure(&f.module, ensure_params(1)).unwrap();
    let card = pending["card_id"].as_str().unwrap();
    wait_for(|| read_state(&f.module, card).0 == "withdrawn");
    let new = open_card(&f.module);
    wait_for(|| read_state(&f.module, &new).2);
    let (old, fresh) = (read_state(&f.module, card).1, read_state(&f.module, &new).1);
    assert_ne!(old, fresh);
    assert_eq!(announced(&f.module), ("pending".into(), Some(new)));
    let asked: Vec<_> = peer
        .vault
        .lock()
        .unwrap()
        .iter()
        .map(|request| request["flow"]["install_id"].clone())
        .collect();
    assert_eq!(asked, [json!(old), json!(fresh)]);
    assert_eq!(peer.requests.lock().unwrap().len(), 1);
    only_revokes(&f.module, &host, &[&old]);
}

#[test]
fn catalog_copy_gets_a_new_card_when_the_vault_goes_away_between_two_keys() {
    let f = Fixture::new();
    install(&f, manifest(1), "return 1;");
    let mut stored = stored_secret_manifest(manifest(1));
    let mut second = stored["secrets"][0].clone();
    second["name"] = json!("second-key");
    stored["secrets"].as_array_mut().unwrap().push(second);
    bind_manifest(&f, stored, "return 1;");
    let peer = Arc::new(CardPeer {
        vault_never_sent: 1.into(),
        vault_cut_on: Some("second-key"),
        ..CardPeer::new(&f.entorhinal.db)
    });
    let consent = Arc::new(CoreConsent::new(peer.clone()));
    let host = Arc::new(RevokeHost::default());
    let f = reopen(f, consent, host.clone(), false);
    let pending = ensure(&f.module, ensure_params(1)).unwrap();
    let card = pending["card_id"].as_str().unwrap();
    // The first key's statement exists, so its install id has to be revoked
    // and can't be used again.
    wait_for(|| read_state(&f.module, card).0 == "withdrawn");
    let old = read_state(&f.module, card).1;
    let new = open_card(&f.module);
    wait_for(|| read_state(&f.module, &new).2);
    assert_ne!(read_state(&f.module, &new).1, old);
    assert_eq!(peer.vault.lock().unwrap().len(), 3);
    only_revokes(&f.module, &host, &[&old]);
}

#[test]
fn catalog_copy_sticky_vault_refusal_retries_after_turn_off_or_new_version() {
    for new_version in [false, true] {
        let f = Fixture::new();
        install_with_stored_secret(&f);
        let peer = Arc::new(CardPeer {
            refuse: true,
            ..CardPeer::new(&f.entorhinal.db)
        });
        let consent = Arc::new(CoreConsent::new(peer.clone()));
        let f = reopen(f, consent, Arc::new(MockHost::new()), false);
        let pending = ensure(&f.module, ensure_params(1)).unwrap();
        let card = pending["card_id"].as_str().unwrap();
        wait_for(|| read_state(&f.module, card).0 == "refused");
        assert_eq!(
            ensure(&f.module, ensure_params(2)).unwrap_err().code,
            "secret_vault_choice_required"
        );
        assert_eq!(peer.vault.lock().unwrap().len(), 1);
        if new_version {
            f.generation(2, vec![f.version(NAME, "2.0.0", manifest(2), "return 2;")]);
            f.apply().unwrap();
            // Generation processing files the replacement without an ensure.
            wait_for(|| !peer.requests.lock().unwrap().is_empty());
            let fresh = ensure(&f.module, ensure_params(2)).unwrap();
            assert_ne!(filed(&f.module, &fresh), card);
        } else {
            turn_off(&f.module, 2).unwrap();
            let fresh = ensure(&f.module, ensure_params(3)).unwrap();
            let fresh = fresh["card_id"].as_str().unwrap();
            assert_ne!(fresh, card);
            wait_for(|| read_state(&f.module, fresh).0 == "refused");
            assert_eq!(peer.vault.lock().unwrap().len(), 2);
        }
        assert_eq!(count(&f.module, "catalog_copy_cards"), 2);
    }
}

fn copy_bus_events(module: &Module) -> Vec<basal_core::bus_outbox::BusEvent> {
    module
        .rt
        .pending_bus_events(64)
        .unwrap()
        .into_iter()
        .filter(|event| event.name == basal_core::bus_outbox::FLOW_COPY_CHANGED)
        .collect()
}

fn copy_bus_body(event: &basal_core::bus_outbox::BusEvent) -> Value {
    serde_json::from_str(&event.body).unwrap()
}

fn next_copy_event(module: &Module, expected: Value, vector_name: Option<&str>) {
    let events = copy_bus_events(module);
    assert_eq!(events.len(), 1, "one eligible copy event");
    let event = &events[0];
    assert_eq!(event.reader, None);
    let body = copy_bus_body(event);
    assert_eq!(body, expected);
    if let Some(name) = vector_name {
        vector(
            name,
            &json!({"subject":format!("ck.account.event.basal.{}.v1", event.name),"body":body}),
        );
    }
    module.rt.bus_event_published(event).unwrap();
}

#[test]
fn catalog_copy_changed_events_are_ordered_inline_and_skip_replays() {
    let f = Fixture::new();
    install(&f, manifest(1), "return 1;");
    let peer = Arc::new(CardPeer::new(&f.entorhinal.db));
    let consent = Arc::new(CoreConsent::new(peer.clone()));
    let f = reopen(f, consent.clone(), Arc::new(MockHost::new()), false);
    let pending = ensure(&f.module, ensure_params(1)).unwrap();
    let card = filed(&f.module, &pending);
    let flow = pending["flow_id"].as_str().unwrap();
    let state = |state: &str, seq: i64, data: Option<(&str, Value)>| {
        let mut body =
            json!({"flow_id":flow,"package":ID,"agent_id":AGENT,"state":state,"seq":seq});
        if let Some((key, value)) = data {
            body[key] = value;
        }
        body
    };
    assert_eq!(ensure(&f.module, ensure_params(1)).unwrap(), pending);
    assert_eq!(
        ensure(&f.module, ensure_params(2)).unwrap()["card_id"],
        card
    );
    let events = copy_bus_events(&f.module);
    assert_eq!(events.len(), 1);
    // The bus drops an id it has just seen, so the id holds the copy's own
    // number, which goes on rising after an older store was put back.
    assert!(
        events[0]
            .message_id
            .ends_with(&format!(":{flow}:{}", event_number(1)))
    );
    f.module.rt.bus_event_retry(&events[0]).unwrap();
    peer.answer(1, Some("decline"));
    consent.poll_once().unwrap();
    assert!(
        copy_bus_events(&f.module).is_empty(),
        "decline cannot overtake the backoff for pending"
    );
    f.module.rt.config().clock.advance(250);
    assert_eq!(
        copy_bus_events(&f.module)[0].message_id,
        events[0].message_id
    );
    next_copy_event(
        &f.module,
        state("pending", event_number(1), Some(("card_id", json!(card)))),
        Some("flow-copy-changed-pending.json"),
    );
    next_copy_event(
        &f.module,
        state("declined", event_number(2), Some(("card_id", json!(card)))),
        Some("flow-copy-changed-declined.json"),
    );

    let fresh = ensure(&f.module, ensure_params(3)).unwrap();
    let fresh = filed(&f.module, &fresh);
    next_copy_event(
        &f.module,
        state("pending", 20_250, Some(("card_id", json!(fresh)))),
        None,
    );
    peer.answer(2, Some("approve"));
    consent.poll_once().unwrap();
    next_copy_event(
        &f.module,
        state("ensured", 20_251, Some(("version", json!(1)))),
        Some("flow-copy-changed-ensured.json"),
    );
    assert_eq!(
        ensure(&f.module, ensure_params(4)).unwrap()["state"],
        "ensured"
    );
    assert!(copy_bus_events(&f.module).is_empty());

    f.generation(2, vec![]);
    f.activate();
    f.apply().unwrap();
    next_copy_event(
        &f.module,
        state("not_installed", 20_252, None),
        Some("flow-copy-changed-not_installed.json"),
    );
    assert_eq!(
        ensure(&f.module, ensure_params(5)).unwrap()["state"],
        "not_installed"
    );
    let off = turn_off(&f.module, 6).unwrap();
    assert_eq!(turn_off(&f.module, 6).unwrap(), off);
    assert!(
        copy_bus_events(&f.module).is_empty(),
        "off while not installed changes no visible state"
    );
}

#[test]
fn copy_event_numbers_go_on_rising_after_an_older_store_was_put_back() {
    let f = Fixture::new();
    install(&f, manifest(1), "return 1;");
    let pending = ensure(&f.module, ensure_params(1)).unwrap();
    assert_eq!(pending["seq"], event_number(1));
    // The older copy of the store has announced nothing yet.
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute("UPDATE catalog_copies SET event_seq=0", [])?;
            Ok(())
        })
        .unwrap();
    f.module.rt.config().clock.advance(1_000);
    turn_off(&f.module, 2).unwrap();
    let last: i64 = f
        .module
        .rt
        .store()
        .read(|c| Ok(c.query_row("SELECT event_seq FROM catalog_copies", [], |r| r.get(0))?))
        .unwrap();
    assert_eq!(last, 21_000);
}

#[derive(Default)]
struct CopyVectors(BTreeMap<String, String>);

fn copy_exchange(f: &Fixture, method: &str, generation: i64) -> Value {
    let params = ensure_params(generation);
    let result = f
        .module
        .handle(&Caller::Core, method, params.clone())
        .unwrap();
    json!({"request":{"method":method,"params":params},"response":{"result":result}})
}

impl CopyVectors {
    fn event(&mut self, f: &Fixture, step: &str, state: &str, nth: i64) -> Value {
        let events = copy_bus_events(&f.module);
        assert_eq!(events.len(), 1, "{step}: one eligible copy event");
        let event = &events[0];
        assert_eq!(event.reader, None);
        let body = copy_bus_body(event);
        assert_eq!(body["package"], ID);
        assert_eq!(body["agent_id"], AGENT);
        assert_eq!(body["state"], state, "{step}: event state");
        assert_eq!(body["seq"], event_number(nth), "{step}: event sequence");
        self.0
            .insert(format!("{step}-event.json"), event.body.clone());
        f.module.rt.bus_event_published(event).unwrap();
        body
    }

    fn exchange(&mut self, name: String, sample: &Value) {
        self.0.insert(
            name,
            format!("{}\n", serde_json::to_string_pretty(sample).unwrap()),
        );
    }

    fn ensure(&mut self, f: &Fixture, step: &str, generation: i64, state: &str, nth: i64) -> Value {
        let exchange = copy_exchange(f, "flow.instance.ensure", generation);
        let reply = &exchange["response"]["result"];
        let body = self.event(f, step, state, nth);
        assert_eq!(reply["generation"], generation);
        assert_eq!(reply["seq"], body["seq"], "{step}: ensure reply sequence");
        for field in ["flow_id", "state", "card_id", "version"] {
            assert_eq!(reply[field], body[field], "{step}: {field}");
        }
        self.exchange(format!("{step}-ensure.json"), &exchange);
        reply.clone()
    }

    fn check(self) {
        self.check_in("flow-copy-changed-v1.1", "BASAL_RECORD_FLOW_COPY_VECTORS");
    }

    fn check_in(self, folder: &str, record_env: &str) {
        let recording = std::env::var_os(record_env);
        let dir = recording.as_ref().map(PathBuf::from).unwrap_or_else(|| {
            Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../test-vectors")
                .join(folder)
        });
        let mut files = self.0;
        let sums = files
            .iter()
            .map(|(name, text)| format!("{:x}  {name}\n", Sha256::digest(text.as_bytes())))
            .collect::<String>();
        files.insert("SHA256SUMS".into(), sums);
        if recording.is_some() {
            std::fs::create_dir_all(&dir).unwrap();
        }
        for (name, text) in files {
            let path = dir.join(&name);
            if recording.is_some() {
                std::fs::write(&path, &text).unwrap();
            }
            assert_eq!(
                std::fs::read(path).unwrap(),
                text.as_bytes(),
                "vector drift: {name}"
            );
        }
    }
}

#[test]
fn catalog_provider_connection_filing_matches_cingulate_sample() {
    let sample = FilingSample::new(include_str!(
        "../../../test-vectors/cingulate-flow-install-entry-statements-v1/connect-phone.json"
    ));
    let f = Fixture::new();
    let mut peer = CardPeer::new(&f.entorhinal.db);
    peer.entry_statement_cards = true;
    peer.entry_filing = Some(sample.clone());
    let peer = Arc::new(peer);
    let f = reopen(
        f,
        Arc::new(CoreConsent::new(peer.clone())),
        Arc::new(RevokeHost::default()),
        false,
    );

    let target = json!({"scheme":"https","host":"api.appstoreconnect.apple.com","path":"/v1/apps"});
    let methods = json!(["DELETE", "GET", "POST"]);
    let mut manifest = super::manifest(1);
    manifest["net"] = json!({"fetch":[{"host":target["host"],"methods":methods}]});
    manifest["secrets"] = json!([{"provider":"appstoreconnect","target":target,"methods":methods}]);
    let mut entry = f.version(NAME, "1.0.0", manifest, "return 1;");
    let check = provider_check(&f, &entry);
    let result = &check["response"]["result"];
    assert_eq!(result["ok"], true, "{result}");
    let code_hash = &result["card_facts"][NAME]["code_hash"];
    assert!(code_hash.is_string());
    entry["connect_ref"] = json!("card:crash.1");
    f.generation(1, vec![entry]);
    f.apply().unwrap();

    let pending = ensure(&f.module, ensure_params(1)).unwrap();
    let card = filed(&f.module, &pending);
    let install_id = read_state(&f.module, card).1;
    let flow = json!({"flow_id":pending["flow_id"],"version":1,"code_hash":code_hash,"install_id":install_id});
    let vault = peer.vault.lock().unwrap();
    assert_eq!(
        vault.as_slice(),
        [json!({"flow":flow,"provider":"appstoreconnect",
        "name":"appstoreconnect","connect_ref":"card:crash.1","target":target,"methods":methods})]
    );
    let requests = peer.requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    sample.assert_filed(&requests[0], &flow);
}

#[test]
fn catalog_provider_connection_files_version_scoped_statements() {
    let f = Fixture::new();
    let mut peer = CardPeer::new(&f.entorhinal.db);
    peer.entry_statement_cards = true;
    let peer = Arc::new(peer);
    let f = reopen(
        f,
        Arc::new(CoreConsent::new(peer.clone())),
        Arc::new(RevokeHost::default()),
        false,
    );
    let mut vectors = CopyVectors::default();
    let v1 = provider_package(&f, 1);
    let mut entry = v1.clone();
    entry["connect_ref"] = json!(PROVIDER_REF);
    f.generation(1, vec![entry]);
    f.apply().unwrap();
    assert_eq!(f.installed(), [(ID.into(), 1)]);
    assert_eq!(stored_connect_ref(&f, 1).as_deref(), Some(PROVIDER_REF));

    let check = provider_check(&f, &v1);
    let result = &check["response"]["result"];
    assert_eq!(result["ok"], true, "{result}");
    assert_eq!(
        result["needs"],
        json!([{"provider":"openai","package":"@example/flow-watch","version":"1.0.0"}])
    );
    let code_hash = result["card_facts"][NAME]["code_hash"].clone();
    vectors.exchange("check-needs.json".into(), &check);

    let mut exchange = copy_exchange(&f, "flow.instance.ensure", 1);
    let pending = &exchange["response"]["result"];
    let card = filed(&f.module, pending);
    let install_id = read_state(&f.module, card).1;
    let flow = json!({"flow_id":pending["flow_id"],"version":1,"code_hash":code_hash,"install_id":install_id});
    let vault = peer.vault.lock().unwrap()[0].clone();
    assert_eq!(
        vault,
        json!({"flow":flow,"provider":"openai","name":"openai","connect_ref":PROVIDER_REF,
        "target":{"host":"api.openai.com","scheme":"https","path":"/apps"},"methods":["GET"]})
    );
    let mut request = peer.requests.lock().unwrap()[0].clone();
    assert_eq!(request["flow_install"]["flow_identity"], flow);
    let carried = &request["flow_install"]["secrets"][0];
    assert_eq!(
        carried["request_id"],
        format!("vault-provider-{install_id}")
    );
    let base64 = base64::engine::general_purpose::URL_SAFE_NO_PAD;
    let mut statement: Value = serde_json::from_slice(
        &base64
            .decode(carried["statement_b64url"].as_str().unwrap())
            .unwrap(),
    )
    .unwrap();
    assert_eq!(statement["flow"], flow);
    assert_eq!(
        statement["connect"],
        json!({"provider":"openai","name":"openai","connect_ref":PROVIDER_REF})
    );

    let mut vault = vault;
    vault["flow"]["install_id"] = json!("<install_id>");
    statement["flow"]["install_id"] = json!("<install_id>");
    statement["request_id"] = json!("<request_id>");
    request["flow_install"]["flow_identity"]["install_id"] = json!("<install_id>");
    request["flow_install"]["secrets"][0] = json!({"request_id":"<request_id>","statement_b64url":base64.encode(statement.to_string())});
    exchange["vault_request"] = json!({"method":"secret.request_flow_approval","params":vault});
    exchange["filed_card"] = json!({"method":"consent.request","params":request});
    vectors.exchange("ensure-provider.json".into(), &exchange);

    let mut v2 = provider_package(&f, 2);
    let v2_ref = "22222222222222222222222222222222";
    v2["connect_ref"] = json!(v2_ref);
    f.generation(2, vec![v2]);
    f.apply().unwrap();
    wait_for(|| peer.requests.lock().unwrap().len() == 2);
    {
        let requests = peer.vault.lock().unwrap();
        let replacement = &requests[1];
        assert_eq!(replacement["name"], requests[0]["name"]);
        assert_eq!(replacement["connect_ref"], v2_ref);
        assert_eq!(replacement["flow"]["version"], 2);
        assert_eq!(replacement["flow"]["flow_id"], flow["flow_id"]);
        assert_ne!(replacement["flow"]["install_id"], flow["install_id"]);
        assert_ne!(replacement["flow"]["code_hash"], flow["code_hash"]);
    }
    assert_eq!(stored_connect_ref(&f, 1).as_deref(), Some(PROVIDER_REF));
    assert_eq!(stored_connect_ref(&f, 2).as_deref(), Some(v2_ref));

    let v3 = provider_package(&f, 3);
    assert_eq!(provider_check(&f, &v3)["response"]["result"]["ok"], true);
    f.generation(3, vec![v3]);
    f.apply().unwrap();
    assert_eq!(stored_connect_ref(&f, 3), None);
    let params = ensure_params(2);
    let error = ensure(&f.module, params.clone()).unwrap_err();
    assert_eq!(error.code, "connect_ref_required");
    assert_eq!(peer.vault.lock().unwrap().len(), 2);
    vectors.exchange(
        "ensure-missing-reference.json".into(),
        &json!({
            "request":{"method":"flow.instance.ensure","params":params},
            "response":{"error":{"code":error.code,"message":error.message}},
        }),
    );
    vectors.check_in("catalog-connect-v1", "BASAL_RECORD_CATALOG_CONNECT_VECTORS");
}

#[test]
fn catalog_provider_connection_refuses_card_without_approvals_capability() {
    let f = Fixture::new();
    let peer = Arc::new(CardPeer::new(&f.entorhinal.db));
    let f = reopen(
        f,
        Arc::new(CoreConsent::new(peer.clone())),
        Arc::new(RevokeHost::default()),
        false,
    );
    let mut entry = provider_package(&f, 1);
    entry["connect_ref"] = json!(PROVIDER_REF);
    f.generation(1, vec![entry]);
    f.apply().unwrap();
    let pending = ensure(&f.module, ensure_params(1)).unwrap();
    let card = pending["card_id"].as_str().unwrap();
    wait_for(|| {
        read_state(&f.module, card).0 == "refused" || !peer.requests.lock().unwrap().is_empty()
    });
    assert!(
        peer.requests.lock().unwrap().is_empty(),
        "the card reached Approvals"
    );
    assert_eq!(peer.vault.lock().unwrap().len(), 1);
    let error = ensure(&f.module, ensure_params(2)).unwrap_err();
    assert_eq!(error.code, "secret_card_unsupported");
    assert_eq!(
        error.message,
        "Approvals can't show this kind of key approval yet"
    );
    assert_eq!(error.detail, Some(json!({"retryable":false})));
}

const PROVIDER_REF: &str = "11111111111111111111111111111111";

fn provider_package(f: &Fixture, version: u32) -> Value {
    let mut manifest = super::manifest(version);
    manifest["changes"] = json!("Connect to the configured provider.");
    manifest["net"] = json!({"fetch":[{"host":"api.openai.com","methods":["GET"]}]});
    manifest["secrets"] = json!([{"provider":"openai","target":{"scheme":"https","host":"api.openai.com","path":"/apps"},"methods":["GET"]}]);
    f.version(NAME, &format!("{version}.0.0"), manifest, "return 1;")
}

fn provider_check(f: &Fixture, package: &Value) -> Value {
    let mut params = check_params(std::slice::from_ref(package));
    params["connect_ref"] = json!("99999999999999999999999999999999");
    let reply = f
        .module
        .handle(&caller(), "catalog_consumer.check", params.clone())
        .unwrap();
    json!({"request":{"method":"catalog_consumer.check","params":params},"response":{"result":reply}})
}

fn stored_connect_ref(f: &Fixture, version: u32) -> Option<String> {
    f.module.rt.store().read(|c| Ok(c.query_row(
        "SELECT json_extract(connect_refs,'$') FROM catalog_installs WHERE package=?1 AND version=?2",
        rusqlite::params![ID, version], |r| r.get(0),
    )?)).unwrap()
}

#[test]
fn catalog_provider_permanent_vault_refusals_do_not_file() {
    for (vault_code, expected) in [
        ("entry_choice_required", "secret_vault_choice_required"),
        ("needs_connect", "needs_connect"),
    ] {
        let f = Fixture::new();
        let mut peer = CardPeer::new(&f.entorhinal.db);
        peer.provider_refusal = Some(vault_code);
        let peer = Arc::new(peer);
        let f = reopen(
            f,
            Arc::new(CoreConsent::new(peer.clone())),
            Arc::new(RevokeHost::default()),
            false,
        );
        let mut entry = provider_package(&f, 1);
        entry["connect_ref"] = json!(PROVIDER_REF);
        f.generation(1, vec![entry]);
        f.apply().unwrap();
        let pending = ensure(&f.module, ensure_params(1)).unwrap();
        let card = pending["card_id"].as_str().unwrap();
        wait_for(|| read_state(&f.module, card).0 == "refused");
        assert_eq!(
            ensure(&f.module, ensure_params(2)).unwrap_err().code,
            expected
        );
        assert!(peer.requests.lock().unwrap().is_empty());
        assert_eq!(peer.vault.lock().unwrap().len(), 1);
    }
}

#[test]
fn catalog_copy_changed_records_event_and_ensure_vectors() {
    let f = Fixture::new();
    install(&f, manifest(1), "return 1;");
    let peer = Arc::new(CardPeer::new(&f.entorhinal.db));
    let consent = Arc::new(CoreConsent::new(peer.clone()));
    let f = reopen(f, consent.clone(), Arc::new(MockHost::new()), false);
    let mut vectors = CopyVectors::default();

    let pending = vectors.ensure(&f, "01-pending", 2, "pending", 1);
    filed(&f.module, &pending);
    peer.answer(1, Some("decline"));
    consent.poll_once().unwrap();
    vectors.ensure(&f, "02-declined", 2, "declined", 2);

    let retry = vectors.ensure(&f, "03-retry", 3, "pending", 3);
    filed(&f.module, &retry);
    peer.answer(2, Some("approve"));
    consent.poll_once().unwrap();
    assert_eq!(ensure(&f.module, ensure_params(3)).unwrap(), retry);
    vectors.ensure(&f, "04-ensured", 4, "ensured", 4);

    vectors.exchange(
        "05-turned-off-remove.json".into(),
        &copy_exchange(&f, "flow.instance.remove", 5),
    );
    vectors.event(&f, "05-turned-off", "not_installed", 5);

    let f = reopen(f, consent, Arc::new(MockHost::new()), false);
    vectors.ensure(&f, "06-after-restart", 6, "pending", 6);

    f.generation(2, vec![]);
    f.activate();
    f.apply().unwrap();
    vectors.ensure(&f, "07-detached", 7, "not_installed", 7);
    assert!(copy_bus_events(&f.module).is_empty());
    vectors.check();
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
    // `catalog-flows-v1` is pinned under its Git tag, so its capture keeps its
    // original bytes; compare today's filing with it without `token_usage`.
    vector_checksum("catalog-flows-v1", "first-use-card-request.json");
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/catalog-flows-v1/first-use-card-request.json");
    let pinned: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let current = json!({"request":{"method":"consent.request","params":request}});
    let (pinned, current) =
        super::pinned_cards::without_token_usage(pinned, current, "/request/params/flow_install");
    assert_eq!(pinned, current, "first-use-card-request.json");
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
fn a_change_is_refused_in_the_same_words_when_the_move_begins_while_it_runs() {
    let f = Fixture::new();
    let mut manifest = manifest(1);
    manifest["params"] = json!({"count":{"type":"integer","min":1,"max":5}});
    manifest["template"] = json!({"max_per_agent":4,"max_lifetime":"1h"});
    f.generation(1, vec![f.version(NAME, "1.0.0", manifest, "return 1;")]);
    f.apply().unwrap();
    let freeze =
        "INSERT INTO agent_move_holds(agent_id,kind,cut_id,at) VALUES (?1,'frozen','fixture',1)";
    let instantiate = || {
        f.module.handle(
            &agent_caller(AGENT),
            "flow.instantiate",
            json!({"template":ID,"params":{"count":1},"expires_in":"30m"}),
        )
    };
    let db = f.entorhinal.db.clone();
    // The op asks for the agent after it was admitted and before it writes.
    *f.catalog.before_agent.lock().unwrap() = Some(Box::new(move || {
        rusqlite::Connection::open(db)
            .unwrap()
            .execute(freeze, [AGENT])
            .unwrap();
    }));
    let raced = instantiate().unwrap_err();
    assert_eq!(raced.code, "agent_moving");
    assert_eq!(raced.detail.as_ref().unwrap()["retryable"], true);
    let late = instantiate().unwrap_err();
    assert_eq!(
        (raced.code, raced.message, raced.detail),
        (late.code, late.message, late.detail)
    );
    assert_eq!(count(&f.module, "template_instances"), 0);
}

fn agent_caller(id: &str) -> Caller {
    Caller::Agent {
        agent_id: id.into(),
        scope_ref: "scope-of-agent".into(),
        scope_kind: subc_protocol::scope::ScopeKind::Head,
    }
}

fn with_workers(f: Fixture) -> Fixture {
    let consent = Arc::new(f.consent.clone());
    reopen(f, consent, Arc::new(MockHost::new()), true)
}

fn first_run(reply: &Value) -> &Value {
    let run = &reply["summary"]["runs"][0];
    assert_eq!(run["state"], "succeeded", "{reply:#}");
    &run["result"]
}

#[test]
fn a_catalog_template_and_its_instance_can_be_dry_run() {
    let f = Fixture::new();
    for version in [1, 2] {
        let mut manifest = manifest(version);
        manifest["params"] = json!({"count":{"type":"integer","min":1,"max":5}});
        manifest["template"] = json!({"max_per_agent":4,"max_lifetime":"1h"});
        manifest["changes"] = json!("Returns another number.");
        let script = format!("return {version} * 10 + params.count;");
        let package = f.version(NAME, &format!("{version}.0.0"), manifest, &script);
        f.generation(i64::from(version), vec![package]);
        f.apply().unwrap();
    }
    let f = with_workers(f);
    let owner = agent_caller(AGENT);
    let dry = |caller: &Caller, params: Value| f.module.handle(caller, "flow.dry_run", params);
    let trigger = json!({"kind":"manual"});
    let reply = dry(
        &owner,
        json!({"flow_id":ID,"params":{"count":1},"trigger":trigger}),
    )
    .unwrap();
    assert_eq!(reply["version"], 2, "the installed version");
    assert_eq!(*first_run(&reply), 21);

    let instance = f
        .module
        .handle(
            &owner,
            "flow.instantiate",
            json!({"template":ID,"params":{"count":3},"expires_in":"30m"}),
        )
        .unwrap();
    let id = &instance["flow_id"];
    for caller in [&owner, &Caller::Operator] {
        let reply = dry(caller, json!({"flow_id":id,"trigger":trigger})).unwrap();
        assert_eq!(reply["version"], 2);
        assert_eq!(*first_run(&reply), 23);
    }
    let refused = |params| dry(&owner, params).unwrap_err().code;
    assert_eq!(
        refused(json!({"flow_id":id,"params":{"count":1}})),
        "params_not_allowed"
    );
    assert_eq!(
        refused(json!({"flow_id":ID,"trigger":trigger})),
        "template_values_required"
    );
}

#[test]
fn a_catalog_copy_without_settings_can_be_dry_run() {
    let f = Fixture::new();
    // This package asks for so little that a copy needs no card.
    install(&f, bound_manifest(1), "return self.agent_id;");
    let copy = ensure(&f.module, ensure_params(1)).unwrap();
    assert_eq!(copy["state"], "ensured");
    let f = with_workers(f);
    let dry = |caller: &Caller, extra: Value| {
        let mut params = json!({"flow_id":copy["flow_id"],"trigger":{"kind":"manual"}});
        for (key, value) in extra.as_object().unwrap() {
            params[key] = value.clone();
        }
        f.module.handle(caller, "flow.dry_run", params)
    };
    for caller in [agent_caller(AGENT), Caller::Operator] {
        let reply = dry(&caller, json!({})).unwrap();
        assert_eq!(reply["version"], 1);
        assert_eq!(*first_run(&reply), AGENT);
    }
    let other = agent_caller("agent_fedcba9876543210");
    for (caller, extra, code) in [
        (&other, json!({}), "not_permitted"),
        (&Caller::Operator, json!({"mode":"live"}), "not_permitted"),
        (&Caller::Operator, json!({"version":2}), "not_found"),
        (
            &Caller::Operator,
            json!({"params":{}}),
            "params_require_package",
        ),
    ] {
        assert_eq!(dry(caller, extra).unwrap_err().code, code);
    }
}

#[test]
fn catalog_copy_card_cut_off_while_being_sent_is_sent_again_unchanged() {
    for restart in [false, true] {
        let f = Fixture::new();
        install_with_stored_secret(&f);
        let peer = Arc::new(CardPeer::new(&f.entorhinal.db));
        peer.lose_reply
            .store(if restart { 0 } else { 2 }, Ordering::Release);
        let consent = Arc::new(CoreConsent::new(peer.clone()));
        let mut f = reopen(f, consent.clone(), Arc::new(MockHost::new()), false);
        let pending = ensure(&f.module, ensure_params(1)).unwrap();
        wait_for(|| !peer.requests.lock().unwrap().is_empty());
        consent.poll_once().unwrap();
        let card = filed(&f.module, &pending);
        if restart {
            // What a stop between marking the send and its reply leaves.
            f.module
                .rt
                .store()
                .write(|tx| {
                    tx.execute(
                        "UPDATE catalog_copy_cards SET sending=1,send_result=NULL,request_id=NULL",
                        [],
                    )?;
                    Ok(())
                })
                .unwrap();
            f = reopen(f, consent.clone(), Arc::new(MockHost::new()), false);
            consent.poll_once().unwrap();
            assert_eq!(filed(&f.module, &pending), card);
        }
        assert_eq!(count(&f.module, "catalog_copy_cards"), 1);
        assert_eq!(peer.vault.lock().unwrap().len(), 1);
        {
            let requests = peer.requests.lock().unwrap();
            assert_eq!(requests.len(), if restart { 2 } else { 3 });
            assert!(requests.iter().all(|request| *request == requests[0]));
        }
        // The answer to the card that did arrive still counts.
        let sent = peer.requests.lock().unwrap().len();
        peer.answer(sent, Some("approve"));
        consent.poll_once().unwrap();
        assert_eq!(read_state(&f.module, card).0, "approved");
    }
}

fn wait_until_unknown(module: &Module) {
    wait_for(|| {
        module
            .rt
            .store()
            .read(|c| {
                Ok(c.query_row(
                    "SELECT send_result IS 'unknown' AND sending=0 FROM catalog_copy_cards",
                    [],
                    |r| r.get(0),
                )?)
            })
            .unwrap()
    });
}

/// Approvals finds a card by its key only while the card is open. Sending it
/// again first would ask the person twice, and lose the answer.
#[test]
fn an_answer_to_a_card_whose_reply_got_lost_is_read_before_the_card_is_sent_again() {
    let f = Fixture::new();
    install(&f, manifest(1), "return 1;");
    let peer = Arc::new(CardPeer::new(&f.entorhinal.db));
    peer.lose_reply.store(1, Ordering::Release);
    let consent = Arc::new(CoreConsent::new(peer.clone()));
    let f = reopen(f, consent, Arc::new(MockHost::new()), false);
    let pending = ensure(&f.module, ensure_params(1)).unwrap();
    let card = pending["card_id"].as_str().unwrap();
    wait_until_unknown(&f.module);
    peer.answer(1, Some("approve"));

    let consent = Arc::new(CoreConsent::new(peer.clone()));
    let f = reopen(f, consent.clone(), Arc::new(MockHost::new()), false);
    wait_for(|| f.module.catalog_filer_passes() >= 1);
    assert_eq!(peer.requests.lock().unwrap().len(), 1);
    let passes = f.module.catalog_filer_passes();
    consent.poll_once().unwrap();
    assert_eq!(read_state(&f.module, card).0, "approved");
    // The end of the read wakes the filer, which finds nothing to send.
    wait_for(|| f.module.catalog_filer_passes() > passes);
    assert_eq!(peer.requests.lock().unwrap().len(), 1);
}

#[test]
fn a_second_card_is_withdrawn_when_the_first_is_answered_while_it_is_sent_again() {
    let f = Fixture::new();
    install(&f, manifest(1), "return 1;");
    let peer = Arc::new(CardPeer::new(&f.entorhinal.db));
    peer.lose_reply.store(1, Ordering::Release);
    let consent = Arc::new(CoreConsent::new(peer.clone()));
    let f = reopen(f, consent.clone(), Arc::new(MockHost::new()), false);
    let pending = ensure(&f.module, ensure_params(1)).unwrap();
    let card = pending["card_id"].as_str().unwrap();
    wait_until_unknown(&f.module);
    let (person, reader) = (peer.clone(), consent.clone());
    *peer.before_reply.lock().unwrap() = Some(Box::new(move || {
        person.answer(1, Some("approve"));
        reader.poll_once().unwrap();
    }));
    // No answer is there yet, so the card is sent again.
    consent.poll_once().unwrap();
    wait_for(|| !f.module.rt.decision_withdrawals_on().unwrap().is_empty());
    assert_eq!(
        f.module.rt.decision_withdrawals_on().unwrap(),
        [(
            basal_host::DecisionPath::Consent("cingulate".into()),
            "card-2".into()
        )]
    );
    assert_eq!(read_state(&f.module, card).0, "approved");
    let answered: String = f
        .module
        .rt
        .store()
        .read(|c| {
            Ok(
                c.query_row("SELECT request_id FROM catalog_copy_cards", [], |r| {
                    r.get(0)
                })?,
            )
        })
        .unwrap();
    assert_eq!(answered, "card-1");
}

#[test]
fn a_catalog_card_that_approvals_lost_is_sent_again_after_a_restart() {
    let f = Fixture::new();
    install(&f, manifest(1), "return 1;");
    let peer = Arc::new(CardPeer::new(&f.entorhinal.db));
    let consent = Arc::new(CoreConsent::new(peer.clone()));
    let mut f = reopen(f, consent, Arc::new(MockHost::new()), false);
    let pending = ensure(&f.module, ensure_params(1)).unwrap();
    let card = filed(&f.module, &pending);
    peer.gone.lock().unwrap().push("card-1");
    // The second restart finds the new card there and sends nothing.
    for _ in 0..2 {
        let consent = Arc::new(CoreConsent::new(peer.clone()));
        f = reopen(f, consent.clone(), Arc::new(MockHost::new()), false);
        consent.poll_once().unwrap();
        wait_for(|| peer.requests.lock().unwrap().len() == 2 && read_state(&f.module, card).2);
    }
    {
        let requests = peer.requests.lock().unwrap();
        assert_eq!(requests[0], requests[1]);
    }
    let consent = Arc::new(CoreConsent::new(peer.clone()));
    let f = reopen(f, consent.clone(), Arc::new(MockHost::new()), false);
    peer.answer(2, Some("approve"));
    consent.poll_once().unwrap();
    assert_eq!(read_state(&f.module, card).0, "approved");
    assert_eq!(peer.requests.lock().unwrap().len(), 2);
}

/// After Approvals' store went back, its answers are read from their start. One
/// of them can be older than this card, but carry the same key.
#[test]
fn an_old_answer_that_is_read_again_does_not_settle_a_newer_card() {
    let f = Fixture::new();
    install(&f, manifest(1), "return 1;");
    let peer = Arc::new(CardPeer::new(&f.entorhinal.db));
    let consent = Arc::new(CoreConsent::new(peer.clone()));
    let f = reopen(f, consent.clone(), Arc::new(MockHost::new()), false);
    filed(&f.module, &ensure(&f.module, ensure_params(1)).unwrap());
    // An older store that was put back doesn't know the first card.
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute("DELETE FROM catalog_copy_cards", [])?;
            Ok(())
        })
        .unwrap();
    let pending = ensure(&f.module, ensure_params(2)).unwrap();
    let card = filed(&f.module, &pending);
    peer.answer(1, Some("approve"));
    peer.answer(1, Some("approve"));
    consent.poll_once().unwrap();
    assert_eq!(read_state(&f.module, card).0, "pending");

    peer.answers.lock().unwrap().pop();
    consent.poll_once().unwrap();
    assert_eq!(read_state(&f.module, card).0, "pending");
    // Approvals may lack the card, so it is sent once more.
    wait_for(|| peer.requests.lock().unwrap().len() == 3 && read_state(&f.module, card).2);
    peer.answer(3, Some("approve"));
    consent.poll_once().unwrap();
    assert_eq!(read_state(&f.module, card).0, "approved");
}

#[test]
fn an_old_answer_does_not_settle_a_new_catalog_card_with_the_same_attempt_number() {
    let f = Fixture::new();
    install(&f, manifest(1), "return 1;");
    let peer = Arc::new(CardPeer::new(&f.entorhinal.db));
    let consent = Arc::new(CoreConsent::new(peer.clone()));
    let f = reopen(f, consent.clone(), Arc::new(MockHost::new()), false);
    filed(&f.module, &ensure(&f.module, ensure_params(1)).unwrap());
    peer.answer(1, Some("approve"));
    // An older store that was put back doesn't know the first card.
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute("DELETE FROM catalog_copy_cards", [])?;
            Ok(())
        })
        .unwrap();
    let pending = ensure(&f.module, ensure_params(2)).unwrap();
    let card = filed(&f.module, &pending);
    {
        let requests = peer.requests.lock().unwrap();
        assert_eq!(requests[0]["dedup_key"], requests[1]["dedup_key"]);
    }
    consent.poll_once().unwrap();
    assert_eq!(read_state(&f.module, card).0, "pending");
    peer.answer(2, Some("approve"));
    consent.poll_once().unwrap();
    assert_eq!(read_state(&f.module, card).0, "approved");
}

#[test]
fn catalog_copy_card_never_confirmed_before_its_statements_expire_starts_a_new_attempt() {
    let f = Fixture::new();
    install_with_stored_secret(&f);
    let host = Arc::new(RevokeHost::default());
    let peer = Arc::new(CardPeer::new(&f.entorhinal.db));
    peer.lose_reply.store(usize::MAX, Ordering::Release);
    let consent = Arc::new(CoreConsent::new(peer.clone()));
    let f = reopen(f, consent.clone(), host.clone(), false);
    let pending = ensure(&f.module, ensure_params(1)).unwrap();
    let card = pending["card_id"].as_str().unwrap();
    let old = read_state(&f.module, card).1;
    wait_for(|| !peer.requests.lock().unwrap().is_empty());
    assert_eq!(count(&f.module, "catalog_copy_cards"), 1);

    peer.expires_at_ms.store(240_000, Ordering::Release);
    f.module.rt.config().clock.set(120_000);
    consent.poll_once().unwrap();
    wait_for(|| read_state(&f.module, card).0 == "withdrawn");
    peer.lose_reply.store(0, Ordering::Release);
    only_revokes(&f.module, &host, &[&old]);
    // The new card is sent without another ensure, which returns the same one.
    let new = open_card(&f.module);
    wait_for(|| read_state(&f.module, &new).2);
    assert_ne!(new, card);
    assert_ne!(read_state(&f.module, &new).1, old);
    assert_eq!(announced(&f.module), ("pending".into(), Some(new.clone())));
    assert_eq!(ensure(&f.module, ensure_params(2)).unwrap()["card_id"], new);
    assert_eq!(count(&f.module, "catalog_copy_cards"), 2);
    let requests = peer.requests.lock().unwrap();
    assert_ne!(
        requests[0]["dedup_key"],
        requests.last().unwrap()["dedup_key"]
    );
}

#[test]
fn catalog_copy_interrupted_ensure_is_refiled_without_another_generation() {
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
    // Agent Coordination repeats an ensure only with the same generation. The
    // stored reply names the old card, so the copy event has to name the new one.
    assert_eq!(ensure(&f.module, ensure_params(1)).unwrap(), pending);
    let new = open_card(&f.module);
    wait_for(|| read_state(&f.module, &new).2);
    assert_ne!(card, new);
    assert_ne!(read_state(&f.module, &new).1, old);
    assert_eq!(announced(&f.module), ("pending".into(), Some(new.clone())));
    only_revokes(&f.module, &host, &[&old]);
    for generation in [2, 3] {
        assert_eq!(
            ensure(&f.module, ensure_params(generation)).unwrap()["card_id"],
            new
        );
    }
    peer.answer(1, Some("decline"));
    consent.poll_once().unwrap();
    let declined = ensure(&f.module, ensure_params(1)).unwrap();
    assert_eq!(declined["state"], "declined");
    assert_eq!(declined["card_id"], new);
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
        floor, 1,
        "a later ensure did not reserve the recovered card"
    );
}

#[test]
fn the_end_of_a_hold_files_a_card_that_the_hold_interrupted() {
    use basal_core::agent_move;
    const CUT: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    for preparing in [false, true] {
        let f = Fixture::new();
        install_with_stored_secret(&f);
        let peer = Arc::new(CardPeer::new(&f.entorhinal.db));
        peer.vault_never_sent.store(usize::MAX, Ordering::Release);
        let consent = Arc::new(CoreConsent::new(peer.clone()));
        let f = reopen(f, consent, Arc::new(RevokeHost::default()), false);
        let pending = ensure(&f.module, ensure_params(1)).unwrap();
        let card = pending["card_id"].as_str().unwrap();
        f.module
            .rt
            .store()
            .write(|tx| {
                agent_move::freeze(tx, AGENT, CUT, 20_000)?.unwrap();
                Ok(())
            })
            .unwrap();
        // The second pass began after the freeze, so it found nothing to send and
        // the worker sleeps without a timer.
        for _ in 0..2 {
            let passes = f.module.catalog_filer_passes();
            f.module.wake_catalog_filer();
            wait_for(|| f.module.catalog_filer_passes() > passes);
        }
        peer.vault_never_sent.store(0, Ordering::Release);
        f.module
            .rt
            .store()
            .write(|tx| {
                // What the freeze leaves of a preparation that was running.
                tx.execute(
                    "UPDATE catalog_copy_cards SET statements_requested=?1",
                    [preparing],
                )?;
                Ok(())
            })
            .unwrap();

        f.module
            .agent_data
            .handle(
                &f.module.rt,
                "agent_data.abort",
                &json!({"refs":[{"ref_kind":"agent","ref":AGENT}],"cutId":CUT}),
            )
            .unwrap();
        let open = open_card(&f.module);
        assert_eq!(open != card, preparing);
        wait_for(|| read_state(&f.module, &open).2);
        assert_eq!(peer.requests.lock().unwrap().len(), 1);
    }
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
        assert_eq!(
            reply,
            json!({
                "state":"declined","card_id":card,"flow_id":pending["flow_id"],
                "generation":generation,"seq":event_number(2)
            })
        );
    }
    assert_eq!(count(&f.module, "flows"), 0);
    let fresh = ensure(&f.module, ensure_params(2)).unwrap();
    assert_eq!(fresh["seq"], event_number(3));
    assert_eq!(ensure(&f.module, ensure_params(2)).unwrap(), fresh);
    assert_eq!(
        ensure(&f.module, ensure_params(1)).unwrap(),
        json!({
            "state":"declined","card_id":card,"flow_id":pending["flow_id"],
            "generation":1,"seq":event_number(2)
        })
    );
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
fn catalog_copy_legacy_replies_do_not_borrow_a_newer_sequence() {
    let f = Fixture::new();
    install(&f, manifest(1), "return 1;");
    let mut pending = ensure(&f.module, ensure_params(1)).unwrap();
    let card = filed(&f.module, &pending).to_owned();
    let remove_cached_field = |path| {
        f.module
            .rt
            .store()
            .write(|tx| {
                tx.execute(
                    "UPDATE catalog_ensure_generations SET reply=json_remove(reply,?1)",
                    [path],
                )?;
                Ok(())
            })
            .unwrap();
    };
    remove_cached_field("$.seq");
    pending.as_object_mut().unwrap().remove("seq");
    assert_eq!(ensure(&f.module, ensure_params(1)).unwrap(), pending);

    assert!(
        f.consent
            .decide(&card, basal_host::consent::CardDecision::Reject, "operator")
    );
    remove_cached_field("$._decline");
    let declined = ensure(&f.module, ensure_params(1)).unwrap();
    assert_eq!(declined["state"], "declined");
    assert_eq!(declined["seq"], event_number(2));

    let fresh = ensure(&f.module, ensure_params(2)).unwrap();
    assert_eq!(fresh["seq"], event_number(3));
    let old = ensure(&f.module, ensure_params(1)).unwrap();
    assert_eq!(old["state"], "declined");
    assert!(old.get("seq").is_none());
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
fn catalog_copy_card_that_lapsed_is_asked_again_by_itself() {
    // After its retention, Approvals keeps only the id of an expired card.
    for tombstone in [false, true] {
        let f = Fixture::new();
        install_with_stored_secret(&f);
        let host = Arc::new(RevokeHost::default());
        let peer = Arc::new(CardPeer::new(&f.entorhinal.db));
        let consent = Arc::new(CoreConsent::new(peer.clone()));
        let f = reopen(f, consent.clone(), host.clone(), false);
        let pending = ensure(&f.module, ensure_params(1)).unwrap();
        let card = filed(&f.module, &pending);
        let old = read_state(&f.module, card).1;
        let expired = if tombstone {
            json!({"elicitation_id":"card-1","state":"expired","settled_at":20_000})
        } else {
            peer.answer(1, None);
            peer.answers.lock().unwrap().pop().unwrap()
        };
        let expire = || {
            peer.answers.lock().unwrap().push(expired.clone());
            consent.poll_once().unwrap();
        };
        expire();
        assert_eq!(read_state(&f.module, card).0, "expired");
        let new = open_card(&f.module);
        assert_ne!(new, card);
        wait_for(|| read_state(&f.module, &new).2);
        assert_ne!(read_state(&f.module, &new).1, old);
        assert_eq!(announced(&f.module), ("pending".into(), Some(new.clone())));

        // The same answer again belongs to the card that is already closed.
        expire();
        assert_eq!(open_card(&f.module), new);
        assert_eq!(count(&f.module, "catalog_copy_cards"), 2);
        assert_eq!(peer.requests.lock().unwrap().len(), 2);
        only_revokes(&f.module, &host, &[&old]);

        peer.answer(2, Some("approve"));
        consent.poll_once().unwrap();
        assert_eq!(read_state(&f.module, &new).0, "approved");
    }
}

#[test]
fn catalog_copy_interrupted_update_refiles_without_an_ensure() {
    let f = Fixture::with_catalog_secrets();
    let mut v2 = manifest(2);
    v2["changes"] = json!("The update adds a secret for example.com.");
    f.generation(1, vec![f.version(NAME, "2.0.0", v2.clone(), "return 2;")]);
    f.apply().unwrap();
    bind_stored_secret(&f, v2.clone(), "return 2;");
    f.generation(2, vec![f.version(NAME, "1.0.0", manifest(1), "return 1;")]);
    f.apply().unwrap();
    let pending = ensure(&f.module, ensure_params(1)).unwrap();
    let first = filed(&f.module, &pending);
    assert!(f.consent.decide(
        first,
        basal_host::consent::CardDecision::Approve,
        "operator"
    ));

    let v2 = f.version(NAME, "2.0.0", stored_secret_manifest(v2), "return 2;");
    f.generation(3, vec![v2]);
    // Commit the reservation without waking the filer, then simulate a crash
    // after it marked the request as started but before it saved the reply.
    refresh(
        &f.module.rt,
        f.entorhinal.as_ref(),
        &f.module.catalog_findings,
        &Wake::default(),
        || {},
    )
    .unwrap();
    let (card, old): (String, String) = f
        .module
        .rt
        .store()
        .write(|tx| {
            Ok(tx.query_row(
                "UPDATE catalog_copy_cards SET statements_requested=1
            WHERE origin='update' AND state='pending' RETURNING card_id,install_id",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?)
        })
        .unwrap();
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
        assert_eq!(read_state(&f.module, card).0, "stale", "{reason}");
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
