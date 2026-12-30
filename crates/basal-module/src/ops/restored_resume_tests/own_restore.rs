use std::collections::BTreeMap;

use basal_core::{NoHooks, RestoreHold, ids, run_store::lock_order::assert_lock_free};
use basal_host::MockCatalog;
use basal_host::catalog_snapshot::CatalogSnapshot;
use basal_host::consent::InstallChoice;
use basal_host::routing::ModuleOpsHost;
use basal_host::subc_catalog::SubcCatalog;
use subc_client_rs::ModuleHandle;

use super::handlers::{answer, apply_answer, details, enable};
use super::*;
use crate::module::Hosts;
use crate::restore_service::{Connection, tests as peer};

mod cases;

const AGENT: &str = "ALF";
const COPIED_CARD: &str = "copied-approval";
const OWN_REASON: &str = "This automation was restored from a backup. It needs your approval again to use its saved key.";
const OTHER_REASON: &str =
    "This automation came from another computer. Approve it before it can run here.";
const KEEP: &str = "keep_all_off";
const SWITCH: &str = "switch_back_on";

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Reply {
    Granted,
    Ended,
    Pending,
    Foreign,
    Unanswered,
}

#[derive(Default)]
struct Vault {
    home_confirmed: AtomicBool,
    status_unanswered: AtomicBool,
    installs: Mutex<BTreeMap<String, (Value, Reply)>>,
    status_reads: Mutex<Vec<String>>,
}

fn install_id(card: &Value) -> &str {
    card["binding"]["install_id"].as_str().unwrap()
}

impl Vault {
    fn set(&self, card: &Value, state: Reply) {
        let id = card["flow_install"]["flow_identity"]["install_id"]
            .as_str()
            .unwrap();
        let expected = json!({"flow_install_id":id,"flow_version":1,
            "flow_code_hash":card["flow_install"]["code_hash"]});
        self.installs
            .lock()
            .unwrap()
            .insert(id.into(), (expected, state));
    }

    fn status(&self, params: Value) -> Result<Value, WireError> {
        let id = params["flow_install_id"].as_str().unwrap();
        self.status_reads.lock().unwrap().push(id.into());
        let installs = self.installs.lock().unwrap();
        let (expected, answer) = &installs[id];
        assert_eq!(&params, expected);
        if self.status_unanswered.load(Ordering::SeqCst) {
            return Err(WireError::TimedOut("no vault reply".into()));
        }
        let (state, record) = match answer {
            Reply::Granted => ("granted", record_for(id)),
            Reply::Ended => ("ended", record_for(id)),
            Reply::Pending => ("pending", record_for(id)),
            Reply::Foreign => ("granted", "foreign-record".into()),
            Reply::Unanswered => unreachable!("an unanswered read does not change the grant"),
        };
        Ok(json!({"items":[{"name":"saved-key","kind":"grant","state":state,"record_id":record}]}))
    }
}

impl Transport for Vault {
    fn cached_catalog_snapshot(&self) -> Option<Arc<CatalogSnapshot>> {
        Some(CatalogSnapshot::from_value(self.catalog().unwrap()).unwrap())
    }

    fn catalog(&self) -> Result<Value, WireError> {
        assert_lock_free();
        Ok(json!({"modules":[{"module_id":"claustrum",
            "capabilities":{"provides":["secret-flow-install-status/v1"]},"ops":[],"events":[]}]}))
    }

    fn flow_head_configured(&self, route: &str) -> bool {
        route == basal_host::flow_scope::flow_route_key(FLOW, 1)
    }

    fn management(&self, module: &str, op: &str, params: Value) -> Result<Value, WireError> {
        assert_lock_free();
        assert_eq!((module, op), ("claustrum", "secret.flow_install_status"));
        self.status(params)
    }

    fn management_with_timeout(
        &self,
        module: &str,
        op: &str,
        params: Value,
        timeout: Duration,
    ) -> Result<Value, WireError> {
        assert_lock_free();
        if (module, op) == ("entorhinal", "agent.where_many") {
            assert_eq!(params, json!({"agentIds":[AGENT]}));
            return Ok(if self.home_confirmed.load(Ordering::SeqCst) {
                json!({"agents":[{"agent_id":AGENT,"known":true,"stale":false,"status":"held_here","epoch":1}]})
            } else {
                json!({"agents":[]})
            });
        }
        assert!(!timeout.is_zero() && timeout <= Duration::from_secs(1));
        self.management(module, op, params)
    }

    fn tool(&self, module: &str, op: &str, _: Value, _: &str) -> Result<Value, WireError> {
        panic!("restore and Resume must not call {module}/{op}");
    }
}

struct Fixture {
    module: Arc<Module>,
    dir: tempfile::TempDir,
    config: Config,
    provider: Arc<Provider>,
    vault: Arc<Vault>,
    saved: Value,
    copied: Value,
    copied_id: String,
}

fn agent() -> Caller {
    Caller::Agent {
        agent_id: AGENT.into(),
        scope_ref: "saved-report-scope".into(),
        scope_kind: subc_protocol::scope::ScopeKind::Head,
    }
}

fn request(flow: &str, keyed: bool) -> Value {
    let mut manifest = json!({"id":flow,"version":1,"title":"Saved report",
        "purpose":"Produce a saved report.","explanation":"Collects changes and records the report.",
        "trigger":{"schedule":{"interval":"1m"}}});
    if keyed {
        manifest["secrets"] = json!([{"name":"saved-key","credential":"key:report",
            "target":{"scheme":"https","host":"x.test","path":"/"},"methods":["GET"]}]);
    }
    json!({"script":"// Saved report\nreturn 42;\n","manifest":serde_json::to_string_pretty(&manifest).unwrap()})
}

impl Fixture {
    fn open(
        dir: &tempfile::TempDir,
        config: &Config,
        provider: &Arc<Provider>,
        vault: &Arc<Vault>,
    ) -> Arc<Module> {
        let catalog = Arc::new(MockCatalog::standard());
        Arc::new(super::super::catalog_status_tests::fixture_with_hosts(
            dir.path(),
            config.clone(),
            Hosts {
                host: Arc::new(ModuleOpsHost::new(
                    vault.clone(),
                    Arc::new(SubcCatalog::new(vault.clone())),
                )),
                transport: vault.clone(),
                catalog,
                consent: provider.clone(),
                hooks: Arc::new(NoHooks),
            },
        ))
    }

    fn new(keyed: bool) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let config = Config {
            clock: Clock::manual(1_000_000),
            ..Default::default()
        };
        let provider = Arc::new(Provider {
            grant: true,
            ..Default::default()
        });
        provider
            .replies
            .lock()
            .unwrap()
            .push_back(Ok(COPIED_CARD.into()));
        let vault = Arc::new(Vault::default());
        vault.home_confirmed.store(true, Ordering::SeqCst);
        let module = Self::open(&dir, &config, &provider, &vault);
        let saved = request(FLOW, keyed);
        let installed = module
            .handle(&agent(), "flow.install", saved.clone())
            .unwrap();
        assert_eq!(installed["outcome"], "card_raised");
        let copied = provider.sends.lock().unwrap().pop().unwrap();
        let copied_id = module.rt.cards(FLOW).unwrap()[0]
            .install_id
            .clone()
            .unwrap();
        if keyed {
            vault.set(&copied, Reply::Granted);
        }
        answer(&module.rt, &copied, COPIED_CARD, InstallChoice::Approved);
        if keyed {
            module.rt.poll_flow_install_keys().unwrap();
            assert_eq!(vault.status_reads.lock().unwrap().remove(0), copied_id);
        }
        assert!(module.rt.flow(FLOW).unwrap().unwrap().enabled);
        Self {
            module,
            dir,
            config,
            provider,
            vault,
            saved,
            copied,
            copied_id,
        }
    }

    fn stage(self, run_id: &str, this_computer: bool) -> Self {
        drop(self.module);
        std::fs::remove_dir_all(self.dir.path().join("run-log")).unwrap();
        let staged =
            Store::open(self.dir.path().join("store.db"), Durability::throwaway()).unwrap();
        let now = self.config.clock.now_ms() + 10;
        self.config.clock.set(now);
        restore_at_rest::prepare(
            &staged,
            Inputs {
                run_id,
                this_computer,
                restored_at_ms: now - 2,
                read_at_ms: now - 1,
            },
        )
        .unwrap();
        drop(staged);
        let module = Self::open(&self.dir, &self.config, &self.provider, &self.vault);
        assert!(matches!(
            module.rt.store().restore_hold(),
            RestoreHold::Held(_)
        ));
        Self { module, ..self }
    }

    fn reopen(self) -> Self {
        drop(self.module);
        let module = Self::open(&self.dir, &self.config, &self.provider, &self.vault);
        Self { module, ..self }
    }

    async fn release(self, run: &str, choice: Option<(&str, usize)>) -> Self {
        let finished = || {
            [
                (
                    json!({"op":"restore.run","run":run}),
                    peer::run_report(run, "finished"),
                ),
                peer::get_active(peer::Reply::Response(json!({"op":"restore.active"}))),
            ]
        };
        let mut steps: Vec<_> = finished().into_iter().collect();
        if choice.is_some() {
            steps.extend(finished());
        }
        steps.push(peer::restart(peer::Reply::Response(
            json!({"op":"module.restart_self","state":"scheduled"}),
        )));
        peer::exercise_at(None, true, true, steps, |_| {}, async |service| {
            if let Some((choice, count)) = choice {
                let shown = self.restore_request(service, "flow.restore_status", json!({})).await;
                assert_eq!(shown["restore"]["run"], run);
                assert_eq!(shown["restore"]["count"], count);
                let review_id = &shown["restore"]["review_id"];
                assert!(review_id.is_string());
                let receipt = self.restore_request(service, "flow.restore_resume", json!({
                    "run":run,"review_id":review_id,"choice":choice,
                })).await;
                assert_eq!(receipt, json!({"restore":null,"released":true,"run":run,"review_id":review_id,"choice":choice}));
            } else {
                let connection = Connection::new(service);
                connection.start_no_review(Arc::downgrade(&self.module));
                assert!(peer::join_job(&connection).await);
            }
        }).await;
        assert!(self.provider.sends.lock().unwrap().is_empty());
        let serving = self.reopen();
        assert!(!matches!(
            serving.module.rt.store().restore_hold(),
            RestoreHold::Held(_)
        ));
        serving
    }

    async fn restore_request(&self, service: &ModuleHandle, method: &str, params: Value) -> Value {
        let frame = json!({"method":method,"params":params}).to_string();
        let wire = serde_json::from_str(&frame).unwrap();
        super::super::restore_request::handle(
            self.module.clone(),
            &Caller::OperatorApp,
            &wire,
            frame.as_bytes(),
            service,
        )
        .await
        .unwrap()
    }

    fn refresh_home(&self) {
        self.module
            .rt
            .refresh_restored_homes(
                self.vault.as_ref(),
                std::time::Instant::now() + Duration::from_secs(5),
                None,
            )
            .unwrap();
    }

    fn wait_origin(&self) -> Option<String> {
        use rusqlite::OptionalExtension as _;
        self.module
            .rt
            .store()
            .read(|c| {
                Ok(c.query_row(
                    "SELECT origin FROM restored_customs WHERE flow_id=?1",
                    [FLOW],
                    |row| row.get(0),
                )
                .optional()?)
            })
            .unwrap()
    }

    fn enabled(&self) -> bool {
        self.module.rt.flow(FLOW).unwrap().unwrap().enabled
    }

    fn ordinary_resume(&self) {
        assert_eq!(self.wait_origin(), None);
        assert!(!self.enabled());
        assert_eq!(
            enable(&self.module, &Caller::OperatorApp).unwrap(),
            json!({"flow_id":FLOW,"state":"enabled","changed":true})
        );
        assert!(self.enabled());
        assert!(self.provider.sends.lock().unwrap().is_empty());
        assert_eq!(self.current_install_id(), self.copied_id);
    }

    fn current_install_id(&self) -> String {
        self.module
            .rt
            .store()
            .read(|c| {
                Ok(c.query_row(
                    "SELECT install_id FROM installs WHERE flow_id=?1 AND version=1",
                    [FLOW],
                    |row| row.get(0),
                )?)
            })
            .unwrap()
    }

    fn press_resume(&self, receipt: &str, reason: &str) -> Value {
        assert!(!self.enabled());
        self.provider
            .replies
            .lock()
            .unwrap()
            .push_back(Ok(receipt.into()));
        let before = self.provider.sends.lock().unwrap().len();
        let result = enable(&self.module, &Caller::OperatorApp).unwrap_err();
        assert_eq!(result.code, "waiting_for_card");
        assert_eq!(result.detail.unwrap()["elicitation_id"], receipt);
        let sends = self.provider.sends.lock().unwrap();
        assert_eq!(sends.len(), before + 1);
        let card = &sends[before];
        assert!(
            card["facts"]
                .as_array()
                .unwrap()
                .iter()
                .any(|fact| { fact["label"] == "Why you're asked" && fact["value"] == reason })
        );
        assert!(
            card["capabilities"]["rows"]
                .as_array()
                .unwrap()
                .iter()
                .any(|row| {
                    row["label"] == "Uses secrets"
                        && row["value"] == "saved-key (credential key:report) for x.test"
                })
        );
        let id = install_id(card);
        assert!(!id.is_empty());
        assert_ne!(id, self.copied_id);
        assert_eq!(card["flow_install"]["flow_identity"]["install_id"], id);
        assert!(
            sends[..before]
                .iter()
                .all(|previous| install_id(previous) != id)
        );
        assert_eq!(card["flow_install"]["script"], self.saved["script"]);
        assert_eq!(
            card["flow_install"]["manifest_json"],
            self.saved["manifest"]
        );
        assert_eq!(
            card["flow_install"]["code_hash"],
            self.copied["flow_install"]["code_hash"]
        );
        let hash = ids::hex(&ids::code_hash(
            self.saved["script"].as_str().unwrap(),
            self.saved["manifest"].as_str().unwrap(),
        ));
        assert_eq!(card["flow_install"]["code_hash"], hash);
        card.clone()
    }
}
