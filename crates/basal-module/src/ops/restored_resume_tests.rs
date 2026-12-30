use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use basal_core::restore_at_rest::{self, FinishDecision, HomeWaitRefresh, Inputs};
use basal_core::test_support::assert_not_in_store_write;
use basal_core::{Clock, Config, Durability, Store};
use basal_host::consent::{CarriedApproval, VaultGrant};
use basal_host::transport::Transport;
use basal_host::{Consent, DecisionPath, DecisionSink};
use base64::Engine as _;

use super::*;

mod handlers;
mod own_restore;
mod vectors;

const FLOW: &str = "saved-report";
const PROVIDER: &str = "approvals";
const KEY_DEADLINE: i64 = 2_000_000;

type DuringSend = Box<dyn FnOnce(&Value) + Send>;

#[derive(Default)]
struct Provider {
    bound: Mutex<Option<String>>,
    read: AtomicBool,
    offline: AtomicBool,
    untracked: AtomicBool,
    locked: AtomicBool,
    grant: bool,
    catalog_reads: AtomicUsize,
    sends: Mutex<Vec<Value>>,
    prepared: Mutex<Vec<Value>>,
    replies: Mutex<VecDeque<Result<String, WireError>>>,
    during_send: Mutex<Option<DuringSend>>,
}

impl Consent for Provider {
    fn attach(&self, _: Arc<dyn DecisionSink>) {}

    fn bind_restore_store(&self, store_id: Option<&str>) -> Result<(), ConsentError> {
        *self.bound.lock().unwrap() = store_id.map(str::to_owned);
        Ok(())
    }

    fn install_catalog(&self) -> Result<(String, Vec<Value>), ConsentError> {
        assert_not_in_store_write();
        self.catalog_reads.fetch_add(1, Ordering::SeqCst);
        if self.offline.load(Ordering::SeqCst) {
            return Err(ConsentError::Unavailable("Approvals is offline".into()));
        }
        Ok((PROVIDER.into(), Vec::new()))
    }

    fn supports_card_presence(&self, _: &str) -> bool {
        true
    }

    fn supports_entry_statement_cards(&self, _: &str) -> bool {
        true
    }

    fn supports_flow_install_grants(&self, _: &str) -> bool {
        self.grant
    }

    fn answers_read(&self, _: &DecisionPath) -> bool {
        self.read.load(Ordering::SeqCst)
    }

    fn prepare_install_statement(
        &self,
        flow: &Value,
        _: &Value,
        _: Option<&str>,
    ) -> Result<PreparedStatement, ConsentError> {
        assert_not_in_store_write();
        self.prepared.lock().unwrap().push(flow.clone());
        if self.locked.load(Ordering::SeqCst) {
            return Err(ConsentError::Secret {
                code: "vault_locked".into(),
                retryable: true,
                vault_message: None,
                vault_detail: None,
            });
        }
        let mut statement = json!({"member_id":"invented-vault","flow":flow,
            "v":"ck-secret-flow-credential-statement/v1",
            "credential":{"name":"saved-key","id":"key:report"}});
        let untracked = self.untracked.load(Ordering::SeqCst);
        if untracked {
            statement["v"] = json!("ck-secret-flow-statement/v1");
            statement.as_object_mut().unwrap().remove("credential");
        }
        let carried = if self.grant {
            CarriedApproval::Grant {
                grant: VaultGrant {
                    record_b64url: URL_SAFE_NO_PAD.encode(
                        json!({"kind":"fleet-grant/v1","id":record_for(flow["install_id"].as_str().unwrap())})
                            .to_string(),
                    ),
                    payload_b64url: URL_SAFE_NO_PAD.encode("unused fixture payload"),
                },
            }
        } else {
            CarriedApproval::Statement {
                statement_b64url: URL_SAFE_NO_PAD.encode(statement.to_string()),
            }
        };
        Ok(PreparedStatement {
            request_id: "saved-key-request".into(),
            carried,
            expires_at_ms: KEY_DEADLINE,
            requires_entry_card: !untracked && !self.grant,
            requires_fleet_statement_card: false,
            fleet_key: self.grant.then(|| basal_host::flow_install_keys::Key {
                kind: basal_host::flow_install_keys::Kind::Grant,
                name: "saved-key".into(),
            }),
        })
    }

    fn file_install(
        &self,
        provider: &str,
        request: &Value,
        _: &InstallCard,
    ) -> Result<String, WireError> {
        assert_not_in_store_write();
        assert_eq!(provider, PROVIDER);
        self.sends.lock().unwrap().push(request.clone());
        if let Some(hook) = self.during_send.lock().unwrap().take() {
            hook(request);
        }
        self.replies
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected Approvals filing")
    }
}

fn record_for(install_id: &str) -> String {
    format!("grant-record-for-{install_id}")
}

struct ConfirmHome;

impl Transport for ConfirmHome {
    fn catalog(&self) -> Result<Value, WireError> {
        panic!("confirming the home needs no catalog");
    }

    fn management(&self, _: &str, _: &str, _: Value) -> Result<Value, WireError> {
        panic!("the home lookup has a deadline");
    }

    fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
        panic!("confirming the home needs no tool");
    }

    fn management_with_timeout(
        &self,
        module: &str,
        op: &str,
        params: Value,
        _: Duration,
    ) -> Result<Value, WireError> {
        assert_eq!((module, op), ("entorhinal", "agent.where_many"));
        assert_eq!(params, json!({"agentIds":["ALF"]}));
        Ok(
            json!({"agents":[{"agent_id":"ALF","known":true,"stale":false,"status":"held_here","epoch":1}]}),
        )
    }
}

fn restored_fixture(
    name: &str,
    keyed: bool,
    loop_override: bool,
) -> (Module, PathBuf, InstallRequest, String, Arc<Provider>) {
    restored_fixture_with_pin(name, keyed, loop_override, 1)
}

fn restored_fixture_with_pin(
    name: &str,
    keyed: bool,
    loop_override: bool,
    pin: u32,
) -> (Module, PathBuf, InstallRequest, String, Arc<Provider>) {
    let mut manifest = json!({
        "id": FLOW, "version": 1, "title":"Saved report", "purpose": "Produce a saved report.",
        "explanation": "Collects changes and records the report.",
        "trigger": {"events":[{"module":"plexus","name":"pull_request_review","version":1}]},
        "ops": [{"module":"plexus","op":"pr.comment"}],
        "net": {"fetch":[{"host":"report.example","methods":["GET"]}]},
    });
    if keyed {
        manifest["secrets"] = json!([{"name":"saved-key","credential":"key:report","methods":["GET"],
            "target":{"scheme":"https","host":"x.test","path":"/"}}]);
    }
    let mut request = InstallRequest {
        script: "// Invented report: no live calls\nreturn 1;\n".into(),
        manifest: serde_json::to_string_pretty(&manifest).unwrap(),
        author: "ALF".into(),
        loop_override: true,
    };
    let config = Config {
        clock: Clock::manual(1_000_000),
        ..Default::default()
    };
    let (donor, dir) = super::catalog_status_tests::fixture_with_config(name, config.clone());
    if pin > 1 {
        let older = donor.rt.install(&request).unwrap();
        donor
            .rt
            .approve(FLOW, 1, &older.code_hash, "older-copied-approval")
            .unwrap();
        manifest["version"] = json!(pin);
        manifest["changes"] = json!("Change the report inputs.");
        request.manifest = serde_json::to_string_pretty(&manifest).unwrap();
    }
    let installed = donor.rt.install(&request).unwrap();
    donor
        .rt
        .approve(FLOW, pin, &installed.code_hash, "copied-approval")
        .unwrap();
    let copied_id = donor.rt.store().write(|tx| {
        let copied_id: String = tx.query_row("SELECT install_id FROM installs WHERE flow_id=?1 AND version=?2", rusqlite::params![FLOW,pin], |r| r.get(0))?;
        tx.execute("UPDATE installs SET loop_override=?2 WHERE flow_id=?1 AND version=?3", rusqlite::params![FLOW,loop_override,pin])?;
        tx.execute("UPDATE flows SET state='disabled',disabled_by='agent:ALF',
            disabled_reason='pause for the report',disabled_at=77 WHERE flow_id=?1", [FLOW])?;
        tx.execute("INSERT INTO install_cards(card_id,flow_id,version,code_hash,author,card,state,created_at,attempt,install_id,decided_by,decided_at)
             VALUES('old-card',?1,?4,?2,'ALF','{}','approved',0,4,?3,'basal',1)",
             rusqlite::params![FLOW, installed.code_hash.as_slice(), copied_id,pin])?;
        Ok(copied_id)
    }).unwrap();
    drop(donor);

    // The staged database has the donor's installs, but not its serving log.
    std::fs::remove_dir_all(dir.join("run-log")).unwrap();
    let path = dir.join("store.db");
    let staged = Store::open(&path, Durability::throwaway()).unwrap();
    let inputs = Inputs {
        run_id: "restored-resume",
        this_computer: false,
        restored_at_ms: 999_998,
        read_at_ms: 999_999,
    };
    restore_at_rest::prepare(&staged, inputs).unwrap();
    drop(staged);
    let held = Store::open_serving(&path, Durability::throwaway()).unwrap();
    restore_at_rest::finish(&held, inputs.run_id, FinishDecision::NoReview).unwrap();
    drop(held);
    let provider = Arc::new(Provider::default());
    let module = super::catalog_status_tests::fixture_at(&dir, config, provider.clone());
    assert_eq!(
        provider.bound.lock().unwrap().as_deref(),
        Some(module.rt.store().store_id())
    );
    assert_eq!(
        module
            .rt
            .refresh_restored_homes(
                &ConfirmHome,
                std::time::Instant::now() + Duration::from_secs(5),
                None
            )
            .unwrap(),
        HomeWaitRefresh::Page {
            cleared: 1,
            next_position: None,
            remaining: false
        }
    );
    request.loop_override = loop_override;
    (module, dir, request, copied_id, provider)
}

#[test]
fn restored_resume_filer_keeps_the_saved_bytes_author_and_loop_warning() {
    let (module, dir, saved, copied_id, provider) =
        restored_fixture("restored-resume-filing", false, true);
    let mut later = saved.clone();
    let mut later_manifest: Value = serde_json::from_str(&later.manifest).unwrap();
    later_manifest["version"] = json!(2);
    later_manifest["changes"] = json!("Change the report inputs.");
    later.manifest = later_manifest.to_string();
    later.script = "return 2;".into();
    module.rt.install(&later).unwrap();
    *provider.replies.lock().unwrap() = [
        Err(WireError::Unknown("receipt lost".into())),
        Ok("new-provider-id".into()),
    ]
    .into();
    let resume = || module.resume_restored(&Caller::Operator, FLOW);
    for _ in 0..2 {
        assert_eq!(
            resume().unwrap(),
            Some(restored_resume::ResumeReply::DeliveryUnknown)
        );
    }
    assert_eq!(provider.sends.lock().unwrap().len(), 1);
    provider.read.store(true, Ordering::SeqCst);
    let confirmed = Some(restored_resume::ResumeReply::Card("new-provider-id".into()));
    assert_eq!(resume().unwrap(), confirmed);
    provider.offline.store(true, Ordering::SeqCst);
    assert_eq!(resume().unwrap(), confirmed);
    let first = module.rt.cards(FLOW).unwrap().pop().unwrap();
    let install_id = first.install_id.unwrap();
    assert_ne!(install_id, copied_id);
    assert_eq!(first.attempt, Some(5));
    let sends = provider.sends.lock().unwrap();
    assert_eq!(sends.len(), 2);
    assert_eq!(sends[0], sends[1]);
    let sent = &sends[0];
    let card = &sent["flow_install"];
    assert_eq!(sent["kind"], "flow_install");
    assert_eq!(sent["binding"]["install_id"], install_id);
    assert_eq!(
        sent["binding"]["restore_store"],
        module.rt.store().store_id()
    );
    assert_eq!(card["code_hash"], code_hash_hex(&first.code_hash));
    assert_eq!(card["script"], saved.script);
    assert_eq!(card["manifest_json"], saved.manifest);
    assert_eq!(card["author"], json!({"agent_id":"ALF"}));
    assert!(
        card["warnings"]
            .as_array()
            .unwrap()
            .iter()
            .any(|w| w["code"] == "loop_override")
    );
    assert_eq!(card["dry_run_summary"]["mode"], "capture");
    assert_eq!(sent["require_presence"], true);
    assert!(
        sent["capabilities"]["rows"]
            .as_array()
            .unwrap()
            .iter()
            .any(|row| {
                row["label"] == "Reaches the web" && row["value"] == "report.example (GET)"
            })
    );
    let warnings = sent["warnings"].as_array().unwrap();
    assert_eq!(
        warnings[0],
        "Why you're asked: This automation came from another computer. Approve it before it can run here."
    );
    // It didn't move here, so the card doesn't say so.
    assert!(!warnings.iter().any(|w| {
        w.as_str()
            .unwrap()
            .starts_with("This automation ran on another computer.")
    }));
    assert!(!module.rt.flow(FLOW).unwrap().unwrap().enabled);
    drop(sends);
    drop(module);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn restored_resume_filer_refuses_a_loop_without_the_saved_override() {
    let (module, dir, _, _, provider) =
        restored_fixture("restored-resume-loop-refusal", false, false);
    let error = module.resume_restored(&Caller::Operator, FLOW).unwrap_err();
    assert_eq!(error.code, "install_refused");
    assert!(error.message.contains("loop"), "{error:?}");
    assert!(provider.sends.lock().unwrap().is_empty());
    assert_eq!(module.rt.cards(FLOW).unwrap()[0].attempt, Some(4));
    drop(module);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn restored_resume_filer_does_not_send_an_untrackable_key_request() {
    let (module, dir, _, _, provider) = restored_fixture("restored-no-status", true, true);
    provider.untracked.store(true, Ordering::SeqCst);
    let error = module.resume_restored(&Caller::Operator, FLOW).unwrap_err();
    assert_eq!(error.code, SECRET_CARD_UNSUPPORTED);
    assert!(provider.sends.lock().unwrap().is_empty());
    assert!(!module.rt.flow(FLOW).unwrap().unwrap().enabled);
    drop(module);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn restored_resume_filer_prepares_keys_for_each_fresh_attempt_only() {
    let (module, dir, _, copied_id, provider) =
        restored_fixture("restored-resume-keyed", true, true);
    provider.offline.store(true, Ordering::SeqCst);
    *provider.replies.lock().unwrap() = [
        Err(WireError::Refused {
            code: "invalid_request".into(),
            message: "scripted refusal".into(),
        }),
        Ok("local-keyed-card".into()),
    ]
    .into();
    let resume = || module.resume_restored(&Caller::Operator, FLOW);
    assert_eq!(resume().unwrap_err().code, "consent_unavailable");
    assert_eq!(module.rt.cards(FLOW).unwrap()[0].attempt, Some(4));
    provider.offline.store(false, Ordering::SeqCst);
    assert_eq!(resume().unwrap_err().code, "consent_refused");
    assert_eq!(
        resume().unwrap(),
        Some(restored_resume::ResumeReply::Card(
            "local-keyed-card".into()
        ))
    );
    assert_eq!(module.rt.cards(FLOW).unwrap()[0].attempt, Some(6));
    let prepared = provider.prepared.lock().unwrap();
    let sends = provider.sends.lock().unwrap();
    assert_eq!(prepared.len(), 2);
    assert_eq!(sends.len(), 2);
    assert_ne!(prepared[0]["install_id"], prepared[1]["install_id"]);
    assert_eq!(sends[0]["dedup_key"], sends[1]["dedup_key"]);
    for (prepared, sent) in prepared.iter().zip(sends.iter()) {
        assert_ne!(prepared["install_id"], copied_id);
        assert_eq!(prepared["install_id"], sent["binding"]["install_id"]);
        assert_eq!(
            sent["flow_install"]["flow_identity"]["install_id"],
            prepared["install_id"]
        );
        assert_eq!(
            sent["flow_install"]["secrets"][0]["request_id"],
            "saved-key-request"
        );
        assert!(sent.get("require_presence").is_none());
    }
    assert!(!module.rt.flow(FLOW).unwrap().unwrap().enabled);
    drop(sends);
    drop(prepared);
    drop(module);
    std::fs::remove_dir_all(dir).unwrap();
}
