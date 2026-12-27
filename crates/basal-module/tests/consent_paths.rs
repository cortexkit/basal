//! Each decision card belongs to the `consent/v1` provider it was raised on.
//! Tests drive the real engine and answer sink directly, without worker
//! execution or polling timers.
mod common;

use basal_core::decisions::{self, CardState};
use basal_host::cingulate_consent::CingulateConsent;
use basal_host::core_consent::decision_request;
use basal_host::mock::MockHost;
use basal_host::transport::{Transport, WireError};
use basal_host::{
    Consent, DecisionCard, DecisionContext, DecisionKind, DecisionOption, DecisionPath,
    DisabledReason, MockCatalog, UnknownReason,
};
use basal_module::{caller::Caller, module::Hosts};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

const PROVIDER: &str = "alternate-consent";
/// A second consent/v1 provider the catalog does not list: cards a test
/// selects onto it stay there, whatever the catalog offers.
const OTHER: &str = "second-consent";

#[derive(Default)]
struct Plane {
    next: u64,
    cursor: i64,
    ack: i64,
    cards: BTreeMap<String, Value>,
    answers: Vec<(i64, Value)>,
}

#[derive(Default)]
struct State {
    listed: bool,
    install_listed: bool,
    card_presence: bool,
    catalog_reads: u64,
    calls: Vec<(String, String, Value)>,
    planes: BTreeMap<String, Plane>,
    fail_request: bool,
    fail_install: Option<WireError>,
    fail_withdraw: Option<WireError>,
    vault_not_found: bool,
    wrong_statement_install: bool,
    prepared: BTreeMap<String, String>,
    fail_ack: bool,
    fail_get: Option<WireError>,
    page_size: usize,
    /// How often Approvals has been started again.
    starts: u64,
}

#[derive(Default)]
struct Wire(Mutex<State>);

impl Wire {
    fn listed(&self, listed: bool) {
        self.0.lock().unwrap().listed = listed;
    }
    fn calls(&self, method: &str) -> Vec<(String, Value)> {
        self.0
            .lock()
            .unwrap()
            .calls
            .iter()
            .filter(|(_, m, _)| m == method)
            .map(|(p, _, v)| (p.clone(), v.clone()))
            .collect()
    }
    fn calls_to(&self, provider: &str, method: &str) -> Vec<Value> {
        self.calls(method)
            .into_iter()
            .filter(|(p, _)| p == provider)
            .map(|(_, v)| v)
            .collect()
    }
    fn starts_again(&self) {
        self.0.lock().unwrap().starts += 1;
    }
    /// The cards that basal has looked up since the last call of this.
    fn looked_up(&self) -> Vec<String> {
        let mut state = self.0.lock().unwrap();
        let mut ids = Vec::new();
        state.calls.retain(|(_, method, params)| {
            let get = method == "consent.get";
            if get {
                ids.push(params["elicitation_id"].as_str().unwrap().to_owned());
            }
            !get
        });
        ids.sort();
        ids
    }
    fn acked(&self, provider: &str) -> i64 {
        self.0.lock().unwrap().planes[provider].ack
    }
    fn settle(&self, provider: &str, id: &str, choice: Option<&str>) {
        self.settle_with(provider, id, choice, |_| {});
    }

    fn settle_with(
        &self,
        provider: &str,
        id: &str,
        choice: Option<&str>,
        alter: impl FnOnce(&mut Value),
    ) {
        let mut state = self.0.lock().unwrap();
        let plane = state.planes.get_mut(provider).unwrap();
        let card = plane.cards.get_mut(id).unwrap();
        card["state"] = json!(if choice.is_some() {
            "answered"
        } else {
            "expired"
        });
        if let Some(choice) = choice {
            card["answered_choice_id"] = json!(choice);
        }
        plane.cursor += 1;
        let mut answer = card.clone();
        alter(&mut answer);
        plane.answers.push((plane.cursor, answer));
    }
}

impl Transport for Wire {
    fn catalog(&self) -> Result<Value, WireError> {
        basal_core::run_store::lock_order::assert_lock_free();
        let mut state = self.0.lock().unwrap();
        state.catalog_reads += 1;
        let mut modules = Vec::new();
        if state.listed {
            modules.push(json!({"module_id":PROVIDER,"capabilities":{"provides":["consent/v1"]}}));
        }
        if state.install_listed {
            modules
                .push(json!({"module_id":"cingulate","capabilities":{"provides":["consent/v1"]}}));
        }
        Ok(json!({"modules":modules}))
    }

    fn cached_catalog_snapshot(
        &self,
    ) -> Option<Arc<basal_host::catalog_snapshot::CatalogSnapshot>> {
        let state = self.0.lock().unwrap();
        let capabilities = if state.card_presence {
            vec!["consent/v1", "card-presence/v1"]
        } else {
            vec!["consent/v1"]
        };
        Some(
            basal_host::catalog_snapshot::CatalogSnapshot::from_value(json!({"modules":[{
                "module_id":"cingulate", "capabilities":{"provides":capabilities},
                "state":"running", "incarnation":"daemon", "spawn":state.starts
            }]}))
            .unwrap(),
        )
    }
    fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
        panic!("no worker or tool execution is needed")
    }
    fn management(&self, provider: &str, method: &str, params: Value) -> Result<Value, WireError> {
        basal_core::run_store::lock_order::assert_lock_free();
        let mut state = self.0.lock().unwrap();
        state
            .calls
            .push((provider.into(), method.into(), params.clone()));
        if provider == "prefrontal"
            && matches!(
                method,
                "flow.install_status"
                    | "flow.install_request"
                    | "flow.revoke"
                    | "flow.target_scope"
                    | "package.approved_versions"
            )
        {
            return Err(WireError::Unreadable(format!(
                "obsolete approval call: {method}"
            )));
        }
        if method == "secret.request_flow_approval" {
            assert_eq!(provider, "claustrum");
            if state.vault_not_found {
                return Err(WireError::Refused {
                    code: "not_found".into(),
                    message: "secret is absent".into(),
                });
            }
            let request_id = "01HF7YAT000000000000000001";
            let mut flow = params["flow"].clone();
            state.prepared.insert(
                flow["install_id"].as_str().unwrap().into(),
                request_id.into(),
            );
            if state.wrong_statement_install {
                flow["install_id"] = json!("another-install");
            }
            let expires = common::T0 + 60_000;
            let statement = json!({"v":"ck-secret-flow-statement/v3","request_id":request_id,"flow":flow,
                "member_id":"fed-computer:22222222222222222222222222222222","request_expires_at_ms":expires,
                "durations":["version"],"secret":{"incarnation":"00000000000000000000000000000149","kind":"agent_api_key","name":"key"},
                "use":{"location":"header:X-Api-Key","rules":[{"host":"x.test","path_prefix":"/repos/a","methods":["GET"]}]}});
            return Ok(json!({"status":"approval_required","request_id":request_id,
                "statement_b64url":URL_SAFE_NO_PAD.encode(statement.to_string()),"expires_at_ms":expires}));
        }
        if method == "secret.revoke_flow_grants" {
            assert_eq!(provider, "claustrum");
            state
                .prepared
                .remove(params["flow_install_id"].as_str().unwrap());
            return Ok(json!({"status":"revoked","grants":0}));
        }
        let install_error = if method == "consent.request" && provider == "cingulate" {
            state.fail_install.take()
        } else {
            None
        };
        if matches!(
            install_error,
            Some(WireError::NeverSent(_) | WireError::Refused { .. })
        ) {
            return Err(install_error.unwrap());
        }
        if method == "consent.withdraw"
            && let Some(error) = state.fail_withdraw.take()
        {
            return Err(error);
        }
        if method == "consent.get"
            && let Some(error) = state.fail_get.take()
        {
            return Err(error);
        }
        let fail_request = std::mem::take(&mut state.fail_request);
        let fail_ack = if method.ends_with(".ack") {
            std::mem::take(&mut state.fail_ack)
        } else {
            false
        };
        let page_size = state.page_size;
        let plane = state.planes.entry(provider.into()).or_default();
        match method {
            "consent.request" => {
                let existing = plane
                    .cards
                    .iter()
                    .find(|(_, c)| {
                        c["state"] == "pending"
                            && params.get("dedup_key").is_some()
                            && c["dedup_key"] == params["dedup_key"]
                    })
                    .map(|(id, c)| (id.clone(), c.clone()));
                let id = if let Some((id, mut old)) = existing {
                    old.as_object_mut().unwrap().remove("elicitation_id");
                    old.as_object_mut().unwrap().remove("state");
                    if old == params {
                        id
                    } else {
                        plane.cards.get_mut(&id).unwrap()["state"] = json!("withdrawn");
                        plane.cursor += 1;
                        plane.next += 1;
                        format!("el_{}", plane.next)
                    }
                } else {
                    plane.next += 1;
                    format!("el_{}", plane.next)
                };
                let mut card = params;
                card["elicitation_id"] = json!(id);
                card["state"] = json!("pending");
                plane.cards.insert(id.clone(), card);
                if let Some(error) = install_error {
                    Err(error)
                } else if fail_request {
                    Err(WireError::Unknown("accepted but reply lost".into()))
                } else {
                    Ok(json!({"elicitation_id":id}))
                }
            }
            "consent.answers" => {
                let since = params["since"].as_i64().unwrap();
                let pending: Vec<_> = plane
                    .answers
                    .iter()
                    .filter(|(c, _)| *c > since && *c > plane.ack)
                    .collect();
                let count = if page_size > 0 {
                    page_size.min(pending.len())
                } else {
                    pending.len()
                };
                let partial = count < pending.len();
                let cursor = if partial {
                    pending[count - 1].0
                } else {
                    plane.cursor
                };
                let records: Vec<_> = pending[..count].iter().map(|(_, v)| v.clone()).collect();
                let mut page = json!({"cursor":cursor,"records":records});
                if partial {
                    page["continuation"] = json!(cursor);
                }
                Ok(page)
            }
            "consent.ack" => {
                if fail_ack {
                    return Err(WireError::Unknown("ack unavailable".into()));
                }
                plane.ack = plane
                    .ack
                    .max(params["cursor"].as_i64().unwrap().min(plane.cursor));
                Ok(json!({"ok":true}))
            }
            "consent.get" => plane
                .cards
                .get(params["elicitation_id"].as_str().unwrap())
                .cloned()
                .ok_or_else(|| WireError::Refused {
                    code: "elicitation_not_owner".into(),
                    message: "this requester has no such card".into(),
                }),
            "consent.withdraw" => {
                let card = plane
                    .cards
                    .get_mut(params["elicitation_id"].as_str().unwrap())
                    .unwrap();
                if card["state"] == "pending" {
                    card["state"] = json!("withdrawn");
                    plane.cursor += 1;
                    return Ok(json!({"withdrawn":true}));
                }
                Ok(json!({"withdrawn":false}))
            }
            _ => panic!("unexpected management call {provider}:{method}"),
        }
    }
}

struct Rig {
    module: Option<basal_module::module::Module>,
    dir: std::path::PathBuf,
    config: basal_module::module::ModuleConfig,
    wire: Arc<Wire>,
    catalog: Arc<MockCatalog>,
    consent: Arc<CingulateConsent>,
}

impl Rig {
    fn new() -> Self {
        Self::with_install(false)
    }

    fn with_install(install_listed: bool) -> Self {
        let dir = common::scratch("consent-paths");
        let mut config = basal_module::module::ModuleConfig {
            store_path: dir.join("basal.db"),
            durability: basal_core::Durability::throwaway(),
            runtime: basal_core::Config {
                clock: basal_core::Clock::manual(common::T0),
                install_gate: basal_core::InstallGate::Off,
                ..Default::default()
            },
            pool: common::pool_config(&common::Options::default()),
            engine: basal_module::engine::EngineConfig::default(),
            dry_run: basal_module::dryrun::DryRunConfig::new(dir.join("dry")),
        };
        let wire = Arc::new(Wire::default());
        if install_listed {
            config.dry_run.max_fires = 0;
            wire.0.lock().unwrap().install_listed = true;
        }
        let consent = Arc::new(CingulateConsent::new(wire.clone()));
        let mut rig = Self {
            module: None,
            dir,
            config,
            wire,
            catalog: Arc::new(MockCatalog::standard()),
            consent,
        };
        rig.start();
        rig
    }
    fn start(&mut self) {
        let host: Arc<dyn basal_host::Host> = if self.wire.0.lock().unwrap().install_listed {
            Arc::new(basal_host::routing::RoutingHost::new(
                Arc::new(basal_host::routing::ModuleOpsHost::new(
                    self.wire.clone(),
                    Arc::new(basal_host::subc_catalog::SubcCatalog::new(
                        self.wire.clone(),
                    )),
                )),
                Arc::new(MockHost::new()),
            ))
        } else {
            Arc::new(MockHost::new())
        };
        self.module = Some(
            basal_module::module::Module::start(
                self.config.clone(),
                Hosts {
                    transport: Arc::new(basal_module::unconfigured::NoWaitingTransport),
                    host,
                    catalog: self.catalog.clone(),
                    consent: self.consent.clone(),
                    hooks: Arc::new(basal_core::NoHooks),
                },
                Arc::new(basal_module::pool::ProcessSpawner::new(&self.config.pool)),
            )
            .unwrap(),
        );
    }
    fn restart(&mut self) {
        drop(self.module.take());
        self.consent = Arc::new(CingulateConsent::new(self.wire.clone()));
        self.start();
    }
    /// Starts again with the store as it is now, but in a world that went on:
    /// `provider` got the answer to card `id`, and a newer store confirmed it.
    fn restart_with_an_older_store(&mut self, provider: &str, id: &str) {
        self.wire.settle(provider, id, Some("approve"));
        let mut state = self.wire.0.lock().unwrap();
        let plane = state.planes.get_mut(provider).unwrap();
        plane.ack = plane.cursor;
        drop(state);
        drop(self.module.take());
        // The run log isn't part of a backup, so none belongs to this store.
        std::fs::remove_dir_all(self.dir.join("run-log")).unwrap();
        self.restart();
    }
    fn m(&self) -> &basal_module::module::Module {
        self.module.as_ref().unwrap()
    }
    fn pass(&self) {
        self.m().engine.pass().unwrap();
    }
    fn record(&self, flow: &str) -> decisions::DecisionRecord {
        self.m()
            .rt
            .decision_cards()
            .unwrap()
            .into_iter()
            .find(|c| c.flow_id == flow)
            .unwrap()
    }
    fn select_path(&self, flow: &str, path: DecisionPath) {
        let seq = self.record(flow).seq;
        assert_eq!(
            self.m().rt.select_decision_path(seq, &path, false).unwrap(),
            (path, false)
        );
        // A card that names its provider may be there already, so it goes out
        // only after the answers of that provider have been read.
        self.consent.poll_once().unwrap();
    }
    fn install(&self, flow: &str) {
        let installed = self.m().rt.install(&basal_core::InstallRequest {
            script: "return 1;".into(), manifest: json!({"id":flow,"version":1,"explanation":"Exercises the declared trigger and grants for a test, without additional effects.","purpose":"Consent path test","trigger":{"events":[{"module":"plexus","name":"pull_request_review","version":1}]}}).to_string(),
            author: "SYNAPSE".into(), loop_override: false,
        }).unwrap();
        self.m()
            .rt
            .approve(flow, 1, &installed.code_hash, "operator")
            .unwrap();
    }
    fn reenable(&self, flow: &str) {
        self.install(flow);
        self.m()
            .rt
            .store()
            .write(|tx| {
                basal_core::install::disable(
                    tx,
                    flow,
                    &basal_core::Actor::Runtime,
                    "run_limit_saturated",
                    common::T0,
                )
                .map_err(|e| basal_core::CoreError::Invalid(e.to_string()))?;
                decisions::record_auto_disable(
                    tx,
                    flow,
                    &DecisionContext::Reenable {
                        disabled_at_ms: common::T0,
                        disabled_reason: DisabledReason::RunLimitSaturated,
                        limit: 10,
                        window_ms: 60_000,
                        saturated_windows: 3,
                    },
                    common::T0,
                )
            })
            .unwrap();
    }
    fn grant(&self, flow: &str) {
        self.install(flow);
        let context = DecisionContext::GrantLost {
            provider: "github".into(),
            grant: "opaque".into(),
            grant_label: "original".into(),
            refused_at_ms: common::T0,
        };
        self.m().rt.store().write(|tx| {
            basal_core::install::disable(tx, flow, &basal_core::Actor::Core, "grant_lost", common::T0)
                .map_err(|e| basal_core::CoreError::Invalid(e.to_string()))?;
            tx.execute("INSERT INTO flow_grant_losses(flow_id,provider,grant_key,grant_label,echoable,run_id,version,state,next_poll_at,lost_at) VALUES (?1,'github','opaque','original',1,'lost-run',1,'polling',?2,?3)", rusqlite::params![flow, common::T0+60_000, common::T0])?;
            tx.execute("INSERT INTO decision_cards(dedup_key,kind,flow_id,version,run_id,instance,card,state,created_at) VALUES (?1,'grant_lost',?2,1,'lost-run',1,?3,'open',?4)", rusqlite::params![decisions::grant_lost_key(flow,"github","opaque"),flow,decisions::context_json(&context).to_string(),common::T0])?;
            Ok(())
        }).unwrap();
    }
    fn repeat_grant(&self, flow: &str) {
        self.m().rt.store().write(|tx| {
            tx.execute("UPDATE flow_grant_losses SET revision=revision+1,grant_label='replacement',lost_at=lost_at+1 WHERE flow_id=?1", [flow])?;
            tx.execute("UPDATE decision_cards SET revision=revision+1,instance=instance+1,card=json_set(card,'$.grant_label','replacement','$.refused_at_ms',(SELECT lost_at FROM flow_grant_losses WHERE flow_id=?1)) WHERE flow_id=?1", [flow])?;
            Ok(())
        }).unwrap();
    }
    fn enable(&self, flow: &str) {
        self.m()
            .rt
            .store()
            .write(|tx| {
                basal_core::install::enable(tx, flow, common::T0)
                    .map_err(|e| basal_core::CoreError::Invalid(e.to_string()))
            })
            .unwrap();
    }
    fn audit(&self, action: &str) -> i64 {
        self.m()
            .rt
            .store()
            .read(|c| {
                Ok(c.query_row(
                    "SELECT count(*) FROM audit WHERE action=?1",
                    [action],
                    |r| r.get(0),
                )?)
            })
            .unwrap()
    }
}

impl Drop for Rig {
    fn drop(&mut self) {
        drop(self.module.take());
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn vector_card(kind: DecisionKind) -> DecisionCard {
    let (context, prompt, options): (DecisionContext, &str, &[(&str, &str, bool)]) = match kind {
        DecisionKind::Reconcile => (
            DecisionContext::Reconcile {
                run_id: "run-x".into(),
                run_admitted_at_ms: 1_780_408_800_000,
                step: Some("writer/send".into()),
                call_key: "call-x".into(),
                // The card shows the op as it was recorded. These pinned
                // Cingulate samples were recorded before the rename, so the
                // text keeps the old module name.
                op: "prefrontal-core.sink.digest".into(),
                attempts: 2,
                unknown_reason: UnknownReason::ConnectionLost,
            },
            "Run 14:00 of flow-x may not have finished: it reached writer/send and lost track of whether the send went out.",
            &[
                ("send_again", "Send again", false),
                ("continue", "Continue: it ran", false),
                ("cancel", "Cancel the run", false),
                ("unresolved", "Leave it unresolved", true),
            ],
        ),
        DecisionKind::Reenable => (
            DecisionContext::Reenable {
                disabled_at_ms: 1_780_409_100_000,
                disabled_reason: DisabledReason::RunLimitSaturated,
                limit: 10,
                window_ms: 60_000,
                saturated_windows: 3,
            },
            "flow-x was turned off because it kept hitting its run limit.",
            &[
                ("reenable", "Re-enable", false),
                ("disabled", "Keep disabled", true),
            ],
        ),
        DecisionKind::GrantLost => (
            DecisionContext::GrantLost {
                provider: "github".into(),
                grant: "opaque:owner/cortexkit/basal:create_issue".into(),
                grant_label: "github: create_issue on cortexkit/basal (owner grant for BASAL)"
                    .into(),
                refused_at_ms: 1_780_409_100_000,
            },
            "flow-x was disabled after github refused its grant at 2026-06-02 14:05 UTC. Check now re-checks the existing grant; keep disabled stops polling. No answer keeps background polling without applying a choice.",
            &[
                ("check_now", "Check now", false),
                ("keep_disabled", "Keep disabled", true),
            ],
        ),
    };
    DecisionCard {
        dedup_key: None,
        flow_id: "flow-x".into(),
        version: 3,
        context,
        title: "Decide about flow-x".into(),
        prompt: prompt.into(),
        no_answer: None,
        args_digest: None,
        options: options
            .iter()
            .map(|(id, label, decline)| DecisionOption {
                id: (*id).into(),
                label: (*label).into(),
                decline: *decline,
            })
            .collect(),
        expires_in_ms: 60_000,
        require_presence: false,
        time_zone: jiff::tz::TimeZone::UTC,
    }
}

#[test]
fn requester_vectors_are_pinned_and_all_three_requests_match_bytes() {
    let dir =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/vectors/consent-requester-v1");
    let manifest = std::fs::read(dir.join("SHA256SUMS")).unwrap();
    assert_eq!(
        format!("{:x}", Sha256::digest(&manifest)),
        "debc4ca40807fae5ad26cf1448f2ff4b062af7ebd0914244b08c9d3efb015642"
    );
    let entries: Vec<_> = String::from_utf8(manifest)
        .unwrap()
        .lines()
        .map(|line| {
            let (hash, file) = line.split_once("  ").unwrap();
            (hash.to_owned(), file.to_owned())
        })
        .collect();
    assert_eq!(entries.len(), 45);
    assert_eq!(std::fs::read_dir(&dir).unwrap().count(), entries.len() + 1);
    for (hash, file) in entries {
        assert_eq!(
            format!(
                "{:x}",
                Sha256::digest(std::fs::read(dir.join(&file)).unwrap())
            ),
            hash,
            "{file}"
        );
    }
    let wire = Arc::new(Wire::default());
    wire.listed(true);
    let consent = CingulateConsent::new(wire.clone());
    for kind in [
        DecisionKind::Reconcile,
        DecisionKind::Reenable,
        DecisionKind::GrantLost,
    ] {
        let card = vector_card(kind);
        let path = consent.decision_path().unwrap();
        consent.raise_decision_on(&path, &card).unwrap();
        let calls = wire.calls("consent.request");
        let (provider, params) = calls.last().unwrap();
        assert_eq!(provider, PROVIDER);
        let bytes =
            serde_json::to_vec(&json!({"method":"consent.request","params":params})).unwrap();
        assert_eq!(
            bytes,
            std::fs::read(dir.join(format!("{}-request.json", kind.as_str()))).unwrap()
        );
        let mut core_body = params.clone();
        core_body.as_object_mut().unwrap().remove("facts");
        let body = serde_json::to_string_pretty(&core_body).unwrap() + "\n";
        assert_eq!(
            body.as_bytes(),
            std::fs::read(dir.join(format!("{}-body.json", kind.as_str()))).unwrap()
        );
    }
}

#[test]
fn new_cards_require_an_advertised_consent_capability() {
    let rig = Rig::new();
    rig.wire.listed(true);
    rig.reenable("modern");
    rig.pass();
    assert_eq!(
        rig.record("modern").consent_path,
        Some(DecisionPath::Consent(PROVIDER.into()))
    );
    assert_eq!(rig.wire.calls("consent.request").len(), 1);
    rig.wire.listed(false);
    rig.reenable("unavailable");
    rig.pass();
    let unavailable = rig.record("unavailable");
    assert_eq!(unavailable.consent_path, None);
    assert_eq!(unavailable.raised_revision, None);
    assert_eq!(rig.wire.calls("consent.request").len(), 1);
}

#[test]
fn answers_on_two_providers_apply_once_and_ack_their_own_owner() {
    let rig = Rig::new();
    rig.reenable("other");
    rig.select_path("other", DecisionPath::Consent(OTHER.into()));
    rig.pass();
    rig.wire.listed(true);
    rig.reenable("modern");
    rig.pass();
    // Independent stores can issue identical ids. Path identity must participate
    // in lookup rather than trusting an elicitation id as globally unique.
    assert_eq!(
        rig.record("other").elicitation_id,
        rig.record("modern").elicitation_id
    );
    rig.wire.settle(OTHER, "el_1", Some("reenable"));
    rig.wire.settle(PROVIDER, "el_1", Some("reenable"));
    rig.wire.settle(PROVIDER, "el_1", Some("reenable"));
    rig.wire.0.lock().unwrap().fail_ack = true;
    assert!(rig.consent.poll_once().is_err());
    rig.consent.poll_once().unwrap();
    assert_eq!(rig.record("other").state, CardState::Applied);
    assert_eq!(rig.record("modern").state, CardState::Applied);
    assert_eq!(rig.audit("flow.reenable"), 2);
    assert_eq!(rig.audit("decision.stale"), 0);
    assert_eq!(
        rig.wire.calls_to(OTHER, "consent.ack"),
        [json!({"cursor":0}), json!({"cursor":1})]
    );
    assert!(
        rig.wire
            .calls_to(PROVIDER, "consent.ack")
            .iter()
            .all(|v| *v == json!({"cursor":2}))
    );
    assert_eq!((rig.wire.acked(OTHER), rig.wire.acked(PROVIDER)), (1, 2));
    assert!(rig.wire.calls("consent.report_execution").is_empty());
}

#[test]
fn updates_and_withdrawals_use_the_raising_path_and_replacement_id() {
    // One card is raised on the listed provider, the other is selected onto an
    // unlisted one. Each keeps its provider after the catalog changes.
    for (listed, owner, stranger) in [(true, PROVIDER, OTHER), (false, OTHER, PROVIDER)] {
        let mut rig = Rig::new();
        rig.wire.listed(listed);
        rig.grant("grant-flow");
        if !listed {
            rig.select_path("grant-flow", DecisionPath::Consent(OTHER.into()));
        }
        rig.pass();
        let original = rig.record("grant-flow");
        let path = DecisionPath::Consent(owner.into());
        assert_eq!(original.consent_path, Some(path.clone()));
        rig.wire.listed(!listed);
        rig.consent.poll_once().unwrap();
        rig.repeat_grant("grant-flow");
        rig.pass();
        let updated = rig.record("grant-flow");
        assert_eq!(updated.consent_path, Some(path));
        assert_eq!(updated.raised_revision, Some(2));
        let calls = rig.wire.calls_to(owner, "consent.request");
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0]["dedup_key"], calls[1]["dedup_key"]);
        assert_eq!(calls[1]["flow_decision"]["grant_label"], "replacement");
        assert_ne!(updated.elicitation_id, original.elicitation_id);
        rig.enable("grant-flow");
        rig.restart();
        rig.pass();
        assert_eq!(
            rig.wire.calls("consent.withdraw"),
            [(
                owner.into(),
                json!({"elicitation_id":updated.elicitation_id.unwrap()})
            )]
        );
        assert!(rig.m().rt.decision_withdrawals_on().unwrap().is_empty());
        assert!(rig.wire.calls_to(stranger, "consent.request").is_empty());
    }
}

#[test]
fn provider_disappearance_keeps_old_answers_and_leaves_new_cards_pending() {
    let rig = Rig::new();
    rig.wire.listed(true);
    rig.reenable("before");
    rig.pass();
    rig.wire.listed(false);
    rig.reenable("after");
    rig.pass();
    rig.wire.settle(PROVIDER, "el_1", Some("reenable"));
    rig.consent.poll_once().unwrap();
    assert_eq!(rig.record("before").state, CardState::Applied);
    assert_eq!(rig.record("after").state, CardState::Open);
    assert_eq!(rig.record("after").consent_path, None);
    assert_eq!(rig.record("after").elicitation_id, None);
    assert_eq!(
        rig.wire.calls("consent.answers"),
        [(PROVIDER.into(), json!({"since":0}))]
    );
    assert_eq!(rig.wire.calls("consent.request").len(), 1);
}

#[test]
fn lost_request_reply_cannot_move_a_card_after_restart() {
    let mut rig = Rig::new();
    rig.wire.listed(true);
    rig.reenable("lost");
    rig.wire.0.lock().unwrap().fail_request = true;
    rig.pass();
    assert!(rig.record("lost").elicitation_id.is_none());
    assert_eq!(
        rig.record("lost").consent_path,
        Some(DecisionPath::Consent(PROVIDER.into()))
    );
    rig.wire.listed(false);
    rig.restart();
    rig.pass();
    assert_eq!(
        rig.wire.calls("consent.request").len(),
        1,
        "the person may have answered it already"
    );
    rig.consent.poll_once().unwrap();
    rig.pass();
    assert_eq!(rig.wire.calls("consent.request").len(), 2);
    assert_eq!(rig.wire.0.lock().unwrap().planes[PROVIDER].cards.len(), 1);
    assert_eq!(rig.record("lost").elicitation_id.as_deref(), Some("el_1"));
}

/// Approvals replaces an open card that is filed again with other words under the
/// same key. So a re-enable card stored before its option said "automation" keeps
/// its label when its first reply was lost.
#[test]
fn a_reenable_card_is_filed_again_with_the_words_it_was_made_with() {
    let filed_twice = |stored_before: bool| {
        let mut rig = Rig::new();
        rig.wire.listed(true);
        rig.reenable("lost");
        if stored_before {
            rig.m()
                .rt
                .store()
                .write(|tx| {
                    let changed = tx.execute(
                        "UPDATE decision_cards SET card=json_remove(card,'$.reenable_words')
                         WHERE flow_id='lost' AND json_extract(card,'$.reenable_words')=2",
                        [],
                    )?;
                    assert_eq!(changed, 1);
                    Ok(())
                })
                .unwrap();
        }
        rig.wire.0.lock().unwrap().fail_request = true;
        rig.pass();
        let record = rig.record("lost");
        assert!(record.elicitation_id.is_none());
        assert_eq!(
            record.consent_path,
            Some(DecisionPath::Consent(PROVIDER.into()))
        );
        rig.restart();
        rig.consent.poll_once().unwrap();
        rig.pass();
        assert_eq!(rig.record("lost").card, record.card);
        assert_eq!(rig.record("lost").elicitation_id.as_deref(), Some("el_1"));
        assert_eq!(rig.wire.0.lock().unwrap().planes[PROVIDER].cards.len(), 1);
        let requests = rig.wire.calls("consent.request");
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].1.to_string(), requests[1].1.to_string());
        requests[1].1.clone()
    };
    let mut before = filed_twice(true);
    let now = filed_twice(false);
    assert_eq!(
        before["options"][0],
        json!({"id":"reenable","label":"Re-enable the flow","effect":"choose"})
    );
    before["options"][0]["label"] = json!("Re-enable the automation");
    assert_eq!(before.to_string(), now.to_string());
}

#[test]
fn paged_cursor_is_durable_and_empty_withdrawal_pages_are_acked() {
    let mut rig = Rig::new();
    rig.wire.listed(true);
    for flow in ["one", "two", "three"] {
        rig.reenable(flow);
        rig.pass();
    }
    rig.wire.0.lock().unwrap().page_size = 1;
    for id in ["el_1", "el_2", "el_3"] {
        rig.wire.settle(PROVIDER, id, Some("reenable"));
    }
    rig.consent.poll_once().unwrap();
    assert_eq!(
        rig.wire.calls("consent.answers"),
        [
            (PROVIDER.into(), json!({"since":0})),
            (PROVIDER.into(), json!({"since":1})),
            (PROVIDER.into(), json!({"since":2})),
        ]
    );
    assert_eq!(
        rig.wire.calls("consent.ack"),
        [
            (PROVIDER.into(), json!({"cursor":1})),
            (PROVIDER.into(), json!({"cursor":2})),
            (PROVIDER.into(), json!({"cursor":3})),
        ]
    );
    rig.restart();
    rig.reenable("four");
    rig.pass();
    // Withdrawals advance the provider's settlement cursor, but consent.answers
    // omits their records. An empty final page must still preserve that cursor.
    rig.wire
        .0
        .lock()
        .unwrap()
        .planes
        .get_mut(PROVIDER)
        .unwrap()
        .cursor = 8;
    rig.consent.poll_once().unwrap();
    assert_eq!(
        rig.wire.calls("consent.answers").last().unwrap().1,
        json!({"since":3})
    );
    assert_eq!(
        rig.wire.calls("consent.ack").last().unwrap().1,
        json!({"cursor":8})
    );
    assert_eq!(
        rig.m()
            .rt
            .decision_answer_cursor(&DecisionPath::Consent(PROVIDER.into()))
            .unwrap(),
        8
    );
}

#[test]
fn malformed_answer_leaves_a_finding_and_does_not_block_either_path() {
    let rig = Rig::new();
    rig.reenable("other");
    rig.select_path("other", DecisionPath::Consent(OTHER.into()));
    rig.pass();
    rig.wire.listed(true);
    rig.reenable("poison");
    rig.pass();
    rig.reenable("valid");
    rig.pass();
    rig.wire.settle(OTHER, "el_1", Some("reenable"));
    rig.wire.settle(PROVIDER, "el_1", Some("reenable"));
    rig.wire.settle(PROVIDER, "el_2", Some("reenable"));
    rig.wire
        .0
        .lock()
        .unwrap()
        .planes
        .get_mut(PROVIDER)
        .unwrap()
        .answers[0]
        .1["flow_decision"] = json!({});
    rig.consent.poll_once().unwrap();
    assert_eq!(rig.record("other").state, CardState::Applied);
    assert_eq!(rig.record("valid").state, CardState::Applied);
    assert_eq!(rig.record("poison").state, CardState::Open);
    assert_eq!(rig.wire.acked(PROVIDER), 2);
    assert_eq!(rig.wire.acked(OTHER), 1);
    assert_eq!(
        rig.m()
            .rt
            .decision_answer_cursor(&DecisionPath::Consent(PROVIDER.into()))
            .unwrap(),
        2
    );
    let diagnostics = rig
        .m()
        .handle(
            &basal_module::caller::Caller::Operator,
            "diagnostics.findings",
            json!({}),
        )
        .unwrap();
    assert!(
        diagnostics
            .to_string()
            .contains("undecodable_decision_answer")
    );
    rig.consent.poll_once().unwrap();
    assert_eq!(rig.audit("flow.reenable"), 2);
}

#[test]
fn retention_tombstone_closes_only_its_owned_card_without_action() {
    let rig = Rig::new();
    rig.reenable("other");
    rig.select_path("other", DecisionPath::Consent(OTHER.into()));
    rig.pass();
    rig.wire.listed(true);
    rig.reenable("retained");
    rig.pass();
    rig.wire.settle(PROVIDER, "el_1", Some("reenable"));
    rig.wire
        .0
        .lock()
        .unwrap()
        .planes
        .get_mut(PROVIDER)
        .unwrap()
        .answers[0]
        .1 = json!({"elicitation_id":"el_1","state":"expired","settled_at":common::T0});
    rig.consent.poll_once().unwrap();
    assert_eq!(rig.record("retained").state, CardState::Expired);
    assert_eq!(rig.record("other").state, CardState::Open);
    assert_eq!(rig.audit("flow.reenable"), 0);
    assert_eq!(rig.wire.calls_to(PROVIDER, "consent.ack").len(), 1);
}

#[test]
fn consent_endpoint_cannot_weaken_v2_body_validation() {
    let wire = Arc::new(Wire::default());
    wire.listed(true);
    let consent = CingulateConsent::new(wire.clone());
    for kind in [
        DecisionKind::Reconcile,
        DecisionKind::Reenable,
        DecisionKind::GrantLost,
    ] {
        let mut card = vector_card(kind);
        card.flow_id = " ".into();
        let path = consent.decision_path().unwrap();
        assert!(consent.raise_decision_on(&path, &card).is_err());
    }
    assert!(wire.calls("consent.request").is_empty());
    assert!(decision_request(&vector_card(DecisionKind::Reconcile)).is_ok());
}

#[test]
fn lost_replacement_reply_recovers_only_the_current_cingulate_grant_answer() {
    let rig = Rig::new();
    rig.wire.listed(true);
    rig.grant("grant-flow");
    rig.pass();
    rig.consent.poll_once().unwrap();
    rig.repeat_grant("grant-flow");
    rig.wire.0.lock().unwrap().fail_request = true;
    rig.pass();
    assert_eq!(
        rig.record("grant-flow").elicitation_id.as_deref(),
        Some("el_1")
    );
    assert_eq!(rig.record("grant-flow").raised_revision, Some(1));
    rig.wire.settle(PROVIDER, "el_2", Some("check_now"));
    rig.consent.poll_once().unwrap();
    assert_eq!(rig.record("grant-flow").state, CardState::Applied);
    assert_eq!(
        rig.record("grant-flow").elicitation_id.as_deref(),
        Some("el_2")
    );
    assert_eq!(rig.audit("grant.check_now"), 1);
    let applied = rig.record("grant-flow");
    rig.m().rt.decision_raised(applied.seq, 1, "el_1").unwrap();
    assert_eq!(
        rig.record("grant-flow").elicitation_id.as_deref(),
        Some("el_2")
    );
}

fn grant_answer(record: &decisions::DecisionRecord, id: &str) -> basal_host::DecisionAnswer {
    let mut body = decision_request(
        &record
            .to_card("flow-x", true, &jiff::tz::TimeZone::UTC, |_| None)
            .unwrap(),
    )
    .unwrap();
    body["elicitation_id"] = json!(id);
    body["state"] = json!("answered");
    body["answered_choice_id"] = json!("check_now");
    basal_host::core_consent::decision_answer(&body).unwrap()
}

#[test]
fn old_context_and_recorded_superseded_ids_cannot_answer_an_outstanding_revision() {
    let rig = Rig::new();
    rig.wire.listed(true);
    rig.grant("grant-flow");
    rig.pass();
    let original = rig.record("grant-flow");
    rig.consent.poll_once().unwrap();
    rig.repeat_grant("grant-flow");
    rig.pass();
    let accepted = rig.record("grant-flow");
    let path = DecisionPath::Consent(PROVIDER.into());
    assert_eq!(
        rig.m()
            .rt
            .answer_decision_on(&path, &grant_answer(&accepted, "unrecognized-id"))
            .unwrap(),
        decisions::Answered::Superseded
    );
    rig.repeat_grant("grant-flow");
    rig.wire.0.lock().unwrap().fail_request = true;
    rig.pass();
    let latest = rig.record("grant-flow");
    let path = DecisionPath::Consent(PROVIDER.into());
    for answer in [
        grant_answer(&original, "el_1"),
        grant_answer(&accepted, "el_2"),
        grant_answer(&latest, "el_1"),
    ] {
        assert_eq!(
            rig.m().rt.answer_decision_on(&path, &answer).unwrap(),
            decisions::Answered::Superseded
        );
        assert_eq!(rig.record("grant-flow").state, CardState::Open);
    }
    assert_eq!(rig.audit("grant.check_now"), 0);
}

#[test]
fn answers_count_again_after_the_providers_store_went_back() {
    let logs = basal_host::test_support::logs::CapturedLogs::new();
    let warnings = || {
        let events = logs.0.lock().unwrap();
        events
            .iter()
            .filter(|(level, fields)| {
                *level == tracing::Level::WARN && fields.contains("went back")
            })
            .count()
    };
    let position = |rig: &Rig| {
        rig.m()
            .rt
            .decision_answer_cursor(&DecisionPath::Consent(PROVIDER.into()))
            .unwrap()
    };
    let rig = Rig::new();
    rig.wire.listed(true);
    for flow in ["one", "two", "three"] {
        rig.reenable(flow);
        rig.pass();
    }
    let plane = |change: &dyn Fn(&mut Plane)| {
        change(rig.wire.0.lock().unwrap().planes.get_mut(PROVIDER).unwrap());
    };
    plane(&|plane| plane.cursor = 39);
    rig.wire.settle(PROVIDER, "el_1", Some("reenable"));
    rig.consent.poll_once().unwrap();
    assert_eq!(rig.record("one").state, CardState::Applied);
    assert_eq!(position(&rig), 40);

    // In the older store the first card's answer isn't acknowledged, so it
    // arrives a second time, together with a new one.
    plane(&|plane| {
        plane.cursor = 1;
        plane.ack = 0;
        for answer in &mut plane.answers {
            answer.0 = 1;
        }
    });
    rig.wire.settle(PROVIDER, "el_2", Some("reenable"));
    rig.consent.poll_once().unwrap();
    assert_eq!(rig.record("two").state, CardState::Applied);
    assert_eq!(rig.audit("flow.reenable"), 2, "each answer counted once");
    assert_eq!(position(&rig), 2);
    assert_eq!(rig.wire.acked(PROVIDER), 2);
    assert_eq!(warnings(), 1);

    rig.wire.settle(PROVIDER, "el_3", Some("reenable"));
    rig.consent.poll_once().unwrap();
    assert_eq!(rig.record("three").state, CardState::Applied);
    assert_eq!(position(&rig), 3);
    assert_eq!(warnings(), 1);
}

#[test]
fn failed_final_ack_is_retried_before_another_card_opens() {
    let mut rig = Rig::new();
    rig.wire.listed(true);
    rig.reenable("modern");
    rig.pass();
    rig.wire.settle(PROVIDER, "el_1", Some("reenable"));
    rig.wire.0.lock().unwrap().fail_ack = true;
    assert!(rig.consent.poll_once().is_err());
    assert_eq!(rig.record("modern").state, CardState::Applied);
    assert_eq!(
        rig.m()
            .rt
            .decision_answer_cursor(&DecisionPath::Consent(PROVIDER.into()))
            .unwrap(),
        1
    );
    // The saved cursor needs its ack even when no card survives the restart.
    rig.restart();
    rig.consent.poll_once().unwrap();
    assert_eq!(rig.wire.acked(PROVIDER), 1);
    rig.reenable("next");
    rig.pass();
    rig.consent.poll_once().unwrap();
    assert_eq!(
        rig.wire.calls_to(PROVIDER, "consent.ack")[1..],
        [json!({"cursor":1})]
    );
    assert_eq!(
        rig.wire.calls("consent.answers").last().unwrap().1,
        json!({"since":1})
    );
    assert_eq!(rig.wire.acked(PROVIDER), 1);
    assert_eq!(rig.audit("flow.reenable"), 1);
}

fn direct_install(rig: &Rig, id: &str, secrets: bool) -> Result<Value, basal_module::ops::OpError> {
    let mut manifest = json!({"id":id,"version":1,"explanation":"Checks install consent and settlement.",
        "purpose":"Install consent test","trigger":{"schedule":{"interval":"1h"}}});
    if secrets {
        manifest["net"] = json!({"fetch":[{"host":"x.test","methods":["GET"]}]});
        manifest["secrets"] = json!([{"name":"key","target":{"scheme":"https","host":"x.test","path":"/repos/a"},"methods":["GET"]}]);
    }
    rig.m().handle(
        &basal_module::caller::Caller::Operator,
        "flow.install",
        json!({"script":"return 1;","manifest":manifest.to_string()}),
    )
}

#[test]
fn install_activation_and_status_do_not_call_prefrontal_approvals() {
    let wire = Arc::new(Wire::default());
    wire.0.lock().unwrap().install_listed = true;
    let consent = Arc::new(CingulateConsent::new(wire.clone()));
    let f = common::fixture(
        "no-prefrontal-approvals",
        common::Options {
            hosts: Some(Hosts {
                transport: wire.clone(),
                host: Arc::new(basal_host::core_host::CoreHost::new(wire.clone())),
                catalog: Arc::new(MockCatalog::standard()),
                consent: consent.clone(),
                hooks: Arc::new(basal_core::NoHooks),
            }),
            dry_run_max_fires: Some(0),
            ..common::Options::with_worker()
        },
    );
    let id = "local-install";
    let manifest = json!({"id":id,"version":1,"explanation":"Checks approval settlement.",
        "purpose":"Check local install authority","trigger":{"schedule":{"interval":"1h"}}});
    let installed = common::install(&f, &Caller::Operator, "return 1;", &manifest);
    assert_eq!(installed["outcome"], "card_raised");
    wire.settle("cingulate", "el_1", Some("approve"));
    consent.poll_once().unwrap();
    let run = common::admit(&f, id, "first");
    f.module.engine.run_until_idle(20).unwrap();
    assert_eq!(
        f.module.rt.run(&run).unwrap().state,
        basal_core::RunState::Succeeded
    );
    assert_eq!(
        f.module
            .handle(&Caller::Core, "flow.install_status", json!({"flow_id":id}))
            .unwrap(),
        json!({"state":"active","code_hash":installed["code_hash"],"approval":{"kind":"card"}})
    );
    for method in [
        "flow.install_status",
        "flow.install_request",
        "flow.revoke",
        "flow.target_scope",
        "package.approved_versions",
    ] {
        assert!(
            wire.calls_to("prefrontal", method).is_empty(),
            "unexpected prefrontal call: {method}"
        );
    }
}

#[test]
fn local_policy_secret_install_requires_a_card_even_with_an_allowed_host() {
    let rig = Rig::with_install(true);
    rig.m()
        .install_settings_for_test()
        .apply(basal_host::install_settings::InstallSettings {
            net_hosts: Some(vec!["x.test".into()]),
            ..Default::default()
        });
    let manifest = json!({"id":"self-secret","version":1,"explanation":"Checks consent for a self install with a vault grant.",
        "purpose":"Secret review","trigger":{"schedule":{"interval":"1h"}},
        "audience":{"kind":"agent","id":"SYNAPSE"},"net":{"fetch":[{"host":"x.test","methods":["GET"]}]},
        "secrets":[{"name":"key","target":{"scheme":"https","host":"x.test","path":"/repos/a"},"methods":["GET"]}]});
    let reply = rig
        .m()
        .handle(
            &common::agent("SYNAPSE"),
            "flow.install",
            json!({"script":"return 1;","manifest":manifest.to_string()}),
        )
        .unwrap();
    assert_eq!(reply["outcome"], "card_raised");
    assert_eq!(rig.wire.calls("secret.request_flow_approval").len(), 1);
    assert_eq!(rig.wire.calls_to("cingulate", "consent.request").len(), 1);
}

#[test]
fn install_cards_settle_exact_bytes_and_reinstall_in_outcome_order() {
    let rig = Rig::with_install(true);
    let grant = direct_install(&rig, "grant", false).unwrap();
    let decline = direct_install(&rig, "decline", false).unwrap();
    let expire = direct_install(&rig, "expire", false).unwrap();
    let refuse = direct_install(&rig, "refuse", false).unwrap();
    assert_eq!(grant["outcome"], "card_raised");
    assert_eq!(
        direct_install(&rig, "grant", false).unwrap()["install_id"],
        grant["install_id"]
    );
    assert_eq!(rig.wire.calls("consent.request").len(), 4);
    rig.wire.settle("cingulate", "el_1", Some("approve"));
    rig.wire.settle("cingulate", "el_2", Some("decline"));
    rig.wire.settle("cingulate", "el_3", None);
    rig.wire
        .0
        .lock()
        .unwrap()
        .planes
        .get_mut("cingulate")
        .unwrap()
        .cards
        .get_mut("el_4")
        .unwrap()["binding"]["code_hash"] = json!("another-binding");
    rig.wire.settle("cingulate", "el_4", Some("approve"));
    // Provider pages may contain records the reader cannot decode.
    {
        let mut state = rig.wire.0.lock().unwrap();
        let plane = state.planes.get_mut("cingulate").unwrap();
        plane.cursor += 1;
        plane
            .answers
            .push((plane.cursor, json!({"eligibility":"undecodable"})));
    }
    rig.consent.poll_once().unwrap();
    assert_eq!(rig.wire.acked("cingulate"), 5);
    assert_eq!(rig.wire.calls("consent.ack").len(), 1);
    let approved = direct_install(&rig, "grant", false).unwrap();
    assert_eq!(approved["code_hash"], grant["code_hash"]);
    assert_eq!(approved["outcome"], "approved");
    assert_eq!(approved["approval"], json!({"kind":"card"}));
    assert_eq!(approved["new"], false);
    assert_eq!(
        direct_install(&rig, "decline", false).unwrap()["outcome"],
        "declined"
    );
    assert_eq!(
        rig.m().rt.cards("decline").unwrap()[0]
            .install_id
            .as_deref(),
        decline["install_id"].as_str()
    );
    for (id, prior, state) in [("expire", expire, "expired"), ("refuse", refuse, "refused")] {
        assert_eq!(rig.m().rt.cards(id).unwrap()[0].state.as_str(), state);
        let refiled = direct_install(&rig, id, false).unwrap();
        assert_eq!(refiled["outcome"], "card_raised");
        assert_eq!(refiled["attempt"], 2);
        assert_ne!(refiled["install_id"], prior["install_id"]);
    }
    // A delayed settlement for the expired attempt cannot approve attempt 2.
    rig.wire.settle("cingulate", "el_3", Some("approve"));
    rig.consent.poll_once().unwrap();
    assert_eq!(
        rig.m().rt.cards("expire").unwrap()[0].state.as_str(),
        "pending"
    );
    let diagnostics = rig
        .m()
        .handle(
            &basal_module::caller::Caller::Operator,
            "diagnostics.findings",
            json!({}),
        )
        .unwrap();
    assert!(diagnostics.to_string().contains("binding_mismatch"));
    assert!(
        diagnostics
            .to_string()
            .contains("undecodable_consent_answer")
    );
}

#[test]
fn first_install_never_sent_cleans_vault_but_timeout_keeps_exact_attempt() {
    let rig = Rig::with_install(true);
    rig.wire.0.lock().unwrap().fail_install = Some(WireError::NeverSent("no route".into()));
    let error = direct_install(&rig, "vault", true).unwrap_err();
    assert_eq!(error.code, "consent_unavailable");
    assert_eq!(error.detail.unwrap()["retryable"], true);
    let old_id = rig.wire.calls("secret.request_flow_approval")[0].1["flow"]["install_id"].clone();
    assert!(rig.wire.0.lock().unwrap().prepared.is_empty());
    assert_eq!(
        rig.wire.calls("secret.revoke_flow_grants")[0].1["flow_install_id"],
        old_id
    );
    let card = rig.m().rt.cards("vault").unwrap().pop().unwrap();
    assert_eq!(card.state.as_str(), "withdrawn");

    rig.wire.0.lock().unwrap().fail_install =
        Some(WireError::TimedOut("accepted but reply lost".into()));
    assert_eq!(
        direct_install(&rig, "vault", true).unwrap_err().code,
        "consent_unavailable"
    );
    let request = &rig.wire.calls("consent.request")[1].1;
    let new_id = &request["flow_install"]["flow_identity"]["install_id"];
    assert_ne!(*new_id, old_id);
    assert_eq!(request["binding"]["attempt"], 2);
    // The card may have arrived. It isn't sent again before the answers of its
    // provider have been read.
    assert_eq!(
        direct_install(&rig, "vault", true).unwrap_err().code,
        "consent_unavailable"
    );
    assert_eq!(rig.wire.calls("consent.request").len(), 2);
    rig.consent.poll_once().unwrap();
    rig.wire.0.lock().unwrap().fail_install =
        Some(WireError::NeverSent("resend did not leave".into()));
    assert_eq!(
        direct_install(&rig, "vault", true).unwrap_err().code,
        "consent_unavailable"
    );
    assert_eq!(rig.wire.calls("secret.request_flow_approval").len(), 2);
    assert_eq!(rig.wire.calls("secret.revoke_flow_grants").len(), 1);
    assert_eq!(rig.wire.calls("consent.request")[2].1, *request);
    let refiled = direct_install(&rig, "vault", true).unwrap();
    assert_eq!(refiled["install_id"], *new_id);
    assert_eq!(rig.wire.calls("consent.request")[3].1, *request);
    rig.wire.settle("cingulate", "el_1", Some("approve"));
    rig.consent.poll_once().unwrap();
    assert_eq!(
        direct_install(&rig, "vault", true).unwrap()["outcome"],
        "approved"
    );
    assert!(
        rig.wire
            .0
            .lock()
            .unwrap()
            .prepared
            .contains_key(new_id.as_str().unwrap())
    );
}

/// Approvals treats a request with other content as a new card that replaces
/// the open one, so a request stored before Basal sent `author.agent_id` and
/// before cards said "automation" must go out again as it is, even when the agent
/// retries from another scope.
#[test]
fn card_stored_without_the_agent_id_is_sent_again_unchanged_after_restart() {
    let mut rig = Rig::with_install(true);
    let manifest = json!({"id":"queue","version":1,"purpose":"Review the queue","explanation":"Checks the queue.","trigger":{"schedule":{"interval":"1h"}}}).to_string();
    let install = |rig: &Rig, scope: &str| {
        rig.m().handle(
            &Caller::Agent {
                agent_id: "SYNAPSE".into(),
                scope_ref: scope.into(),
                scope_kind: subc_protocol::scope::ScopeKind::Head,
            },
            "flow.install",
            json!({"script":"return 1;","manifest":manifest}),
        )
    };
    rig.wire.0.lock().unwrap().fail_install = Some(WireError::TimedOut("reply lost".into()));
    assert_eq!(
        install(&rig, "scope-first").unwrap_err().code,
        "consent_unavailable"
    );
    let mut stored = rig.wire.calls("consent.request")[0].1.clone();
    assert_eq!(
        stored["flow_install"]["author"],
        json!({"scope":"scope-first","agent_id":"SYNAPSE"})
    );

    // What the previous version stored: the same request without the member and
    // with the words of that time.
    stored["flow_install"]["author"] = json!({"scope":"scope-first"});
    assert_eq!(stored["title"], "New automation");
    stored["title"] = json!("New flow");
    let label = &mut stored["facts"][1]["label"];
    assert_eq!(label, "Automation");
    *label = json!("Flow");
    rig.m()
        .rt
        .store()
        .write(|tx| {
            assert_eq!(
                tx.execute(
                    "UPDATE install_cards SET request=?1 WHERE flow_id='queue' AND request IS NOT NULL",
                    [stored.to_string()],
                )?,
                1
            );
            Ok(())
        })
        .unwrap();
    rig.restart();
    rig.consent.poll_once().unwrap();

    let reply = install(&rig, "scope-second").unwrap();
    assert_eq!(reply["outcome"], "card_raised");
    assert_eq!(reply["attempt"], 1);
    let requests = rig.wire.calls("consent.request");
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[1].1.to_string(), stored.to_string());

    // The card is open now, so another install returns it without sending.
    let repeated = install(&rig, "scope-third").unwrap();
    assert_eq!(repeated["card_id"], reply["card_id"]);
    assert_eq!(rig.wire.calls("consent.request").len(), 2);
}

/// Approvals treats a request with other content as a new card that replaces
/// the open one, so an open card filed when Basal still sent `token_usage` and
/// stored `token_cap` and `token_window` in the card's fields must go out again
/// with exactly the request it was filed with, even when the agent retries
/// from another scope.
#[test]
fn card_stored_with_token_members_is_sent_again_unchanged_after_restart() {
    let mut rig = Rig::with_install(true);
    let manifest = json!({"id":"queue","version":1,"purpose":"Review the queue","explanation":"Checks the queue.","trigger":{"schedule":{"interval":"1h"}}}).to_string();
    let install = |rig: &Rig, scope: &str| {
        rig.m().handle(
            &Caller::Agent {
                agent_id: "SYNAPSE".into(),
                scope_ref: scope.into(),
                scope_kind: subc_protocol::scope::ScopeKind::Head,
            },
            "flow.install",
            json!({"script":"return 1;","manifest":manifest}),
        )
    };
    rig.wire.0.lock().unwrap().fail_install = Some(WireError::TimedOut("reply lost".into()));
    assert_eq!(
        install(&rig, "scope-first").unwrap_err().code,
        "consent_unavailable"
    );
    let mut stored = rig.wire.calls("consent.request")[0].1.clone();
    assert!(stored["flow_install"].get("token_usage").is_none());

    // What the previous version stored: `token_usage` on the outbound request
    // and `token_cap` and `token_window` in the card's local fields.
    stored["flow_install"]["token_usage"] = json!({
        "window":"1d","fresh_input":0,"cache_write":0,"output":0,"cache_read":0
    });
    rig.m()
        .rt
        .store()
        .write(|tx| {
            let stored_fields: String = tx.query_row(
                "SELECT card FROM install_cards WHERE flow_id='queue'",
                [],
                |row| row.get(0),
            )?;
            let mut fields: Value = serde_json::from_str(&stored_fields).unwrap();
            assert!(fields.get("token_cap").is_none());
            assert!(fields.get("token_window").is_none());
            fields["token_cap"] = Value::Null;
            fields["token_window"] = Value::Null;
            assert_eq!(
                tx.execute(
                    "UPDATE install_cards SET request=?1, card=?2 WHERE flow_id='queue' AND request IS NOT NULL",
                    rusqlite::params![stored.to_string(), fields.to_string()],
                )?,
                1
            );
            Ok(())
        })
        .unwrap();
    rig.restart();
    rig.consent.poll_once().unwrap();

    let reply = install(&rig, "scope-second").unwrap();
    assert_eq!(reply["outcome"], "card_raised");
    assert_eq!(reply["attempt"], 1);
    let requests = rig.wire.calls("consent.request");
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[1].1.to_string(), stored.to_string());

    // The card is open now, so another install returns it without sending.
    let repeated = install(&rig, "scope-third").unwrap();
    assert_eq!(repeated["card_id"], reply["card_id"]);
    assert_eq!(rig.wire.calls("consent.request").len(), 2);
}

#[test]
fn different_vault_install_identity_refuses_without_filing() {
    let rig = Rig::with_install(true);
    rig.wire.0.lock().unwrap().wrong_statement_install = true;
    assert_eq!(
        direct_install(&rig, "vault", true).unwrap_err().code,
        "secret_statement_mismatch"
    );
    assert!(rig.wire.calls("consent.request").is_empty());
    assert!(rig.wire.0.lock().unwrap().prepared.is_empty());
}

#[test]
fn install_ack_debt_survives_restart_after_last_card_settles() {
    let mut rig = Rig::with_install(true);
    direct_install(&rig, "grant", false).unwrap();
    rig.wire.0.lock().unwrap().card_presence = true;
    rig.wire.settle("cingulate", "el_1", Some("approve"));
    rig.wire.0.lock().unwrap().fail_ack = true;
    assert!(rig.consent.poll_once().is_err());
    assert_eq!(rig.wire.acked("cingulate"), 0);
    assert_eq!(
        direct_install(&rig, "grant", false).unwrap()["outcome"],
        "approved"
    );
    rig.restart();
    rig.consent.poll_once().unwrap();
    assert_eq!(rig.wire.acked("cingulate"), 1);
    assert_eq!(rig.wire.calls("consent.ack").len(), 2);
    rig.consent.poll_once().unwrap();
    assert_eq!(rig.wire.calls("consent.ack").len(), 2);
}

#[test]
fn install_presence_approval_requires_the_verified_mark_after_restart() {
    let mut rig = Rig::with_install(true);
    rig.wire.0.lock().unwrap().card_presence = true;
    direct_install(&rig, "grant", false).unwrap();
    assert_eq!(
        rig.wire.calls("consent.request")[0].1["require_presence"],
        true
    );

    rig.wire.0.lock().unwrap().card_presence = false;
    rig.restart();
    rig.wire
        .settle_with("cingulate", "el_1", Some("approve"), |answer| {
            answer.as_object_mut().unwrap().remove("require_presence");
        });
    rig.consent.poll_once().unwrap();
    assert_eq!(
        rig.m().rt.flow("grant").unwrap().unwrap().approved_version,
        None
    );
    assert_eq!(rig.wire.acked("cingulate"), 1);

    let sample: Value = serde_json::from_str(include_str!(
        "../../../test-vectors/cingulate-flow-install-presence-v1/flow-install-presence-desktop-approve-reply.json"
    )).unwrap();
    let presence = &sample["result"]["elicitation"]["presence"];
    assert_eq!(presence, "verified");
    rig.wire
        .settle_with("cingulate", "el_1", Some("approve"), |answer| {
            answer["presence"] = presence.clone();
        });
    rig.consent.poll_once().unwrap();
    assert_eq!(
        rig.m().rt.flow("grant").unwrap().unwrap().approved_version,
        Some(1)
    );
    assert_eq!(rig.wire.acked("cingulate"), 2);
}

#[test]
fn decision_presence_approval_requires_the_verified_mark_after_restart() {
    let mut rig = Rig::with_install(true);
    {
        let mut state = rig.wire.0.lock().unwrap();
        state.card_presence = true;
        state.fail_request = true;
    }
    rig.reenable("paused");
    rig.pass();
    let filed = rig.record("paused");
    assert!(filed.require_presence);
    assert!(filed.elicitation_id.is_none());
    assert_eq!(
        rig.wire.calls("consent.request")[0].1["require_presence"],
        true
    );

    rig.wire.0.lock().unwrap().card_presence = false;
    rig.restart();
    rig.consent.poll_once().unwrap();
    rig.pass();
    let requests = rig.wire.calls("consent.request");
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0], requests[1]);
    let id = rig.record("paused").elicitation_id.unwrap();
    rig.wire.settle("cingulate", &id, Some(decisions::REENABLE));
    rig.consent.poll_once().unwrap();
    assert_eq!(rig.record("paused").state, CardState::Open);
    assert_eq!(rig.wire.acked("cingulate"), 1);

    rig.wire
        .settle_with("cingulate", &id, Some(decisions::REENABLE), |answer| {
            answer["presence"] = json!("verified");
        });
    rig.consent.poll_once().unwrap();
    assert_eq!(rig.record("paused").state, CardState::Applied);
    assert_eq!(rig.wire.acked("cingulate"), 2);
}

#[test]
fn one_page_applies_both_package_versions_and_a_decision_with_the_install_answer() {
    let rig = Rig::with_install(true);
    rig.reenable("paused");
    rig.pass();
    let decision_id = rig.record("paused").elicitation_id.unwrap();
    let install = direct_install(&rig, "plain", false).unwrap();
    let mut package_ids = Vec::new();
    for version in [1, 2] {
        let mut manifest = json!({"id":"package","version":version,"purpose":"Render the package card","explanation":"Package settlement is durable.","trigger":{"schedule":{"interval":"1h"}}});
        if version == 2 {
            manifest["changes"] = json!("Change the package version.");
        }
        let manifest = manifest.to_string();
        let script = "return 1;";
        package_ids.push(
            rig.m()
                .handle(
                    &Caller::Core,
                    "package.register",
                    json!({"manifest":manifest,"script":script}),
                )
                .unwrap()["install_id"]
                .clone(),
        );
    }
    rig.wire
        .settle("cingulate", &decision_id, Some(decisions::REENABLE));
    rig.wire.settle("cingulate", "el_4", Some("allow"));
    rig.wire.settle("cingulate", "el_3", Some("allow"));
    rig.wire.settle("cingulate", "el_2", Some("approve"));
    rig.consent.poll_once().unwrap();
    assert_eq!(rig.wire.acked("cingulate"), 4);
    assert_eq!(rig.wire.calls("consent.ack").len(), 1);
    assert_eq!(rig.record("paused").state, CardState::Applied);
    assert_eq!(
        direct_install(&rig, "plain", false).unwrap()["code_hash"],
        install["code_hash"]
    );
    rig.m().rt.store().read(|conn| {
        let rows: Vec<String> = conn.prepare("SELECT install_id FROM package_approvals WHERE state='approved' AND approval_kind='card' ORDER BY version")?.query_map([], |row| row.get(0))?.collect::<rusqlite::Result<_>>()?;
        assert_eq!(json!(rows), json!(package_ids));
        let created: bool = conn.query_row("SELECT EXISTS(SELECT 1 FROM flows WHERE flow_id='package')", [], |row| row.get(0))?;
        assert!(!created);
        Ok(())
    }).unwrap();
}

#[test]
fn package_gate_timeout_resends_the_exact_registration_attempt() {
    let rig = Rig::with_install(true);
    let manifest = json!({"id":"package","version":1,"purpose":"File a package card","explanation":"A lost reply must not create a replacement card.","trigger":{"schedule":{"interval":"1h"}}}).to_string();
    let register = || {
        rig.m().handle(
            &Caller::Core,
            "package.register",
            json!({"manifest":manifest,"script":"return 1;"}),
        )
    };
    rig.wire.0.lock().unwrap().fail_install = Some(WireError::TimedOut("reply lost".into()));
    assert_eq!(register().unwrap_err().code, "consent_unavailable");
    let install_id: String = rig.m().rt.store().read(|conn| {
        Ok(conn.query_row(
            "SELECT a.install_id FROM package_approvals a JOIN package_cards c USING(package,version) \
             WHERE a.package='package' AND a.version=1 AND a.install_id=c.install_id",
            [],
            |row| row.get(0),
        )?)
    }).unwrap();
    rig.consent.poll_once().unwrap();
    let registered = register().unwrap();
    assert_eq!(registered["outcome"], "card_raised");
    assert_eq!(registered["attempt"], 1);
    let file = rig.wire.calls("consent.request");
    assert_eq!(file.len(), 2);
    assert_eq!(file[0].1, file[1].1);
    assert_eq!(registered["install_id"], install_id);
    assert_eq!(file[0].1["binding"]["attempt"], 1);
}

fn seed_catalog_install_card(rig: &Rig, id: &str, state: &str, age_days: i64) {
    let decided_at = common::T0 - age_days * 24 * 60 * 60 * 1000;
    rig.m()
        .rt
        .store()
        .write(|tx| {
            tx.execute(
                "INSERT INTO catalog_copy_cards
            (flow_id,version,attempt,card_id,origin,code_hash,install_id,intent_seq,state,
             created_at,decided_at,provider,request_id,send_result)
            VALUES (?1,1,1,?1,'ensure',zeroblob(32),?1,0,?2,?3,?3,?4,?1,'filed')",
                rusqlite::params![id, state, decided_at, OTHER],
            )?;
            Ok(())
        })
        .unwrap();
    rig.wire
        .0
        .lock()
        .unwrap()
        .planes
        .entry(OTHER.into())
        .or_default()
        .cards
        .insert(id.into(), json!({"elicitation_id":id,"state":"pending"}));
}

#[test]
fn catalog_install_withdrawal_survives_startup() {
    let mut rig = Rig::new();
    seed_catalog_install_card(&rig, "recent", "superseded", 1);
    seed_catalog_install_card(&rig, "old", "superseded", 8);
    for state in ["pending", "approved", "declined", "expired"] {
        seed_catalog_install_card(&rig, state, state, 1);
    }
    rig.restart();
    rig.pass();
    rig.pass();
    assert_eq!(
        rig.wire.calls("consent.withdraw"),
        [(OTHER.into(), json!({"elicitation_id":"recent"}))]
    );
}

#[test]
fn catalog_install_withdrawal_retries_until_the_provider_is_settled() {
    let rig = Rig::new();
    seed_catalog_install_card(&rig, "copy", "pending", 0);
    rig.m()
        .rt
        .store()
        .write(|tx| basal_core::cards::supersede_catalog_attempt(tx, "copy", common::T0))
        .unwrap();
    rig.wire.0.lock().unwrap().fail_withdraw = Some(WireError::TimedOut("reply lost".into()));
    rig.pass();
    assert_eq!(rig.wire.calls_to(OTHER, "consent.withdraw").len(), 1);
    // The provider had already settled the card by the time the retry arrived.
    rig.wire.settle(OTHER, "copy", Some("approve"));
    rig.m().rt.config().clock.advance(60_000);
    rig.pass();
    rig.pass();
    assert_eq!(
        rig.wire.calls_to(OTHER, "consent.withdraw"),
        vec![json!({"elicitation_id":"copy"}); 2]
    );
    assert!(rig.m().rt.decision_withdrawals_on().unwrap().is_empty());
}

#[test]
fn withdrawal_final_refusals_are_removed_and_logged_once() {
    #[derive(Clone, Default)]
    struct Logs(Arc<Mutex<Vec<(tracing::Level, String)>>>);
    impl tracing::Subscriber for Logs {
        fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            struct Fields(String);
            impl tracing::field::Visit for Fields {
                fn record_debug(
                    &mut self,
                    field: &tracing::field::Field,
                    value: &dyn std::fmt::Debug,
                ) {
                    self.0.push_str(&format!("{}={value:?};", field.name()));
                }
            }
            let mut fields = Fields(String::new());
            event.record(&mut fields);
            self.0
                .lock()
                .unwrap()
                .push((*event.metadata().level(), fields.0));
        }
        fn enter(&self, _: &tracing::span::Id) {}
        fn exit(&self, _: &tracing::span::Id) {}
    }
    let logs = Logs::default();
    tracing::subscriber::with_default(logs.clone(), || {
        for code in [
            "elicitation_not_owner",
            "elicitation_not_found",
            "not_found",
        ] {
            let rig = Rig::new();
            seed_catalog_install_card(&rig, code, "pending", 0);
            rig.m()
                .rt
                .store()
                .write(|tx| basal_core::cards::supersede_catalog_attempt(tx, code, common::T0))
                .unwrap();
            rig.wire.0.lock().unwrap().fail_withdraw = Some(WireError::Refused {
                code: code.into(),
                message: "gone".into(),
            });
            rig.pass();
            rig.pass();
            assert!(
                rig.m().rt.decision_withdrawals_on().unwrap().is_empty(),
                "{code}"
            );
            assert_eq!(rig.wire.calls_to(OTHER, "consent.withdraw").len(), 1);
            assert_eq!(
                logs.0
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|(level, fields)| *level == tracing::Level::INFO
                        && fields.contains(&format!("elicitation_id={code}"))
                        && fields.contains(&format!("code={code}")))
                    .count(),
                1,
                "{code}"
            );
        }
    });
}

#[test]
fn withdrawal_unavailable_waits_sixty_seconds_before_retrying() {
    let rig = Rig::new();
    seed_catalog_install_card(&rig, "retry", "pending", 0);
    rig.m()
        .rt
        .store()
        .write(|tx| basal_core::cards::supersede_catalog_attempt(tx, "retry", common::T0))
        .unwrap();
    rig.wire.0.lock().unwrap().fail_withdraw = Some(WireError::Refused {
        code: "unavailable".into(),
        message: "warming".into(),
    });
    rig.pass();
    assert_eq!(rig.m().rt.decision_withdrawals_on().unwrap().len(), 1);
    rig.m().rt.config().clock.advance(59_999);
    rig.pass();
    assert_eq!(rig.wire.calls_to(OTHER, "consent.withdraw").len(), 1);
    assert_eq!(rig.m().rt.decision_withdrawals_on().unwrap().len(), 1);
    rig.m().rt.config().clock.advance(1);
    rig.pass();
    assert_eq!(rig.wire.calls_to(OTHER, "consent.withdraw").len(), 2);
    assert!(rig.m().rt.decision_withdrawals_on().unwrap().is_empty());
}

#[test]
fn install_withdrawal_finishes_when_the_provider_no_longer_knows_the_id() {
    let rig = Rig::new();
    seed_catalog_install_card(&rig, "forgotten", "pending", 0);
    rig.m()
        .rt
        .store()
        .write(|tx| basal_core::cards::supersede_catalog_attempt(tx, "forgotten", common::T0))
        .unwrap();
    rig.wire.0.lock().unwrap().fail_withdraw = Some(WireError::Refused {
        code: "elicitation_not_found".into(),
        message: "unknown id".into(),
    });
    rig.pass();
    rig.pass();
    assert_eq!(
        rig.wire.calls_to(OTHER, "consent.withdraw"),
        [json!({"elicitation_id":"forgotten"})]
    );
    assert!(rig.m().rt.decision_withdrawals_on().unwrap().is_empty());
}

#[test]
fn flow_install_withdrawal_of_a_superseded_version() {
    let rig = Rig::with_install(true);
    assert_eq!(
        direct_install(&rig, "flow", false).unwrap()["outcome"],
        "card_raised"
    );
    let runtime = &rig.m().rt;
    let newer = runtime
        .install(&basal_core::InstallRequest {
            manifest: json!({"id":"flow","version":2,"explanation":"Supersedes a pending install.",
            "purpose":"Install consent test","changes":"Update the flow.",
            "trigger":{"schedule":{"interval":"1h"}}})
            .to_string(),
            script: "return 2;".into(),
            author: "operator".into(),
            loop_override: false,
        })
        .unwrap();
    runtime
        .approve("flow", 2, &newer.code_hash, "operator")
        .unwrap();
    assert_eq!(runtime.cards("flow").unwrap()[0].state.as_str(), "stale");
    rig.pass();
    rig.pass();
    assert_eq!(
        rig.wire.calls("consent.withdraw"),
        [("cingulate".into(), json!({"elicitation_id":"el_1"}))]
    );
}

#[test]
fn install_answer_page_retries_a_failed_commit_without_a_second_settlement() {
    let rig = Rig::with_install(true);
    direct_install(&rig, "grant", false).unwrap();
    rig.wire.settle("cingulate", "el_1", Some("approve"));
    rig.m().rt.store().write(|tx| {
        tx.execute_batch("CREATE TRIGGER reject_approval BEFORE UPDATE OF state ON installs WHEN NEW.state='approved' BEGIN SELECT RAISE(ABORT,'forced approval failure'); END")?;
        Ok(())
    }).unwrap();
    assert!(rig.consent.poll_once().is_err());
    assert_eq!(rig.wire.acked("cingulate"), 0);
    assert_eq!(
        rig.m().rt.cards("grant").unwrap()[0].state.as_str(),
        "pending"
    );
    rig.m()
        .rt
        .store()
        .write(|tx| {
            tx.execute_batch("DROP TRIGGER reject_approval")?;
            Ok(())
        })
        .unwrap();
    rig.consent.poll_once().unwrap();
    assert_eq!(rig.wire.acked("cingulate"), 1);
    assert_eq!(
        direct_install(&rig, "grant", false).unwrap()["outcome"],
        "approved"
    );
}

#[test]
fn install_replay_skips_the_card_byte_limit_for_stored_approved_bytes() {
    let rig = Rig::with_install(true);
    let script = "return 1;";
    let manifest = json!({"id":"legacy-approved","version":2,"purpose":"Legacy approval", "explanation":"An older approved flow.",
        "trigger":{"schedule":{"interval":"1h"}},"changes":"🛠".repeat(400)}).to_string();
    let hash = basal_core::ids::code_hash(script, &manifest);
    rig.m().rt.store().write(|tx| {
        tx.execute("INSERT INTO flows(flow_id,approved_version,created_at) VALUES('legacy-approved',2,0)", [])?;
        tx.execute("INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,installed_at,approved_at,approval_ref,approval_kind)
            VALUES('legacy-approved',2,?1,?2,?3,'operator','approved',0,1,'legacy-card','card')", rusqlite::params![hash.as_slice(),manifest,script])?;
        Ok(())
    }).unwrap();
    let reply = rig
        .m()
        .handle(
            &basal_module::caller::Caller::Operator,
            "flow.install",
            json!({"script":script,"manifest":manifest}),
        )
        .unwrap();
    assert_eq!(reply["outcome"], "approved");
    assert_eq!(reply["new"], false);
    assert!(rig.wire.calls("consent.request").is_empty());
}

#[test]
fn install_approval_requires_card_proof_independently_of_import_provenance() {
    use basal_core::install::{ApprovalProof, ApprovalProvenance, approve};
    let rig = Rig::with_install(true);
    direct_install(&rig, "vault", true).unwrap();
    let hash = rig.m().rt.cards("vault").unwrap()[0].code_hash;
    rig.m()
        .rt
        .store()
        .write(|tx| {
            let approve_with = |proof| {
                approve(
                    tx,
                    "vault",
                    1,
                    &hash,
                    ("import", ApprovalProvenance::Import),
                    proof,
                    common::T0,
                    &Default::default(),
                )
            };
            assert!(
                approve_with(ApprovalProof::Other)
                    .unwrap_err()
                    .to_string()
                    .contains("secrets require explicit card")
            );
            assert_eq!(
                basal_core::install::flow(tx, "vault")?
                    .unwrap()
                    .approved_version,
                None
            );
            approve_with(ApprovalProof::Card).unwrap();
            Ok(())
        })
        .unwrap();
    assert_eq!(
        direct_install(&rig, "vault", true).unwrap()["approval"],
        json!({"kind":"import"})
    );
}

#[test]
fn install_accepts_a_delayed_grant_after_the_vault_statement_expires() {
    let rig = Rig::with_install(true);
    rig.wire.0.lock().unwrap().card_presence = true;
    rig.wire.0.lock().unwrap().fail_install = Some(WireError::TimedOut("reply lost".into()));
    assert_eq!(
        direct_install(&rig, "vault", true).unwrap_err().code,
        "consent_unavailable"
    );
    let filed = &rig.wire.calls("consent.request")[0].1;
    assert!(filed.get("require_presence").is_none());
    assert!(filed["flow_install"]["secrets"].is_array());
    rig.consent.poll_once().unwrap();
    assert_eq!(
        rig.m().rt.flow("vault").unwrap().unwrap().approved_version,
        None
    );
    rig.wire.0.lock().unwrap().fail_install = Some(WireError::Refused {
        code: "elicitation_expired".into(),
        message: "the resend's vault statement expired".into(),
    });
    assert_eq!(
        direct_install(&rig, "vault", true).unwrap_err().code,
        "consent_unavailable"
    );
    let requests = rig.wire.calls("consent.request");
    assert_eq!(requests[0], requests[1]);
    assert_eq!(rig.wire.calls("secret.request_flow_approval").len(), 1);
    assert!(rig.wire.calls("secret.revoke_flow_grants").is_empty());
    // Confirm delivery before expiry: an unconfirmed attempt can be replaced
    // once its statements expire, even if a reply to that send arrives later.
    let confirmed = direct_install(&rig, "vault", true).unwrap();
    assert_eq!(confirmed["outcome"], "card_raised");
    assert_eq!(confirmed["attempt"], 1);
    assert_eq!(rig.wire.calls("consent.request")[2], requests[0]);

    // The provider accepted the batch before expiry but delivers the answer later.
    rig.wire.settle("cingulate", "el_1", Some("approve"));
    rig.m().rt.config().clock.advance(120_000);
    rig.consent.poll_once().unwrap();
    let approved = direct_install(&rig, "vault", true).unwrap();
    assert_eq!(approved["outcome"], "approved");
    assert_eq!(approved["approval"], json!({"kind":"card"}));
    assert_eq!(approved["card_id"], confirmed["card_id"]);
    assert_eq!(approved["attempt"], confirmed["attempt"]);
    assert_eq!(
        rig.m().rt.cards("vault").unwrap()[0].install_id.as_deref(),
        confirmed["install_id"].as_str()
    );
    assert_eq!(rig.wire.calls("consent.request").len(), 3);
    assert_eq!(rig.wire.calls("secret.request_flow_approval").len(), 1);
    assert!(rig.wire.calls("secret.revoke_flow_grants").is_empty());
}

#[test]
fn an_open_install_card_is_sent_again_after_an_older_store_was_put_back() {
    let mut rig = Rig::with_install(true);
    let raised = direct_install(&rig, "open", false).unwrap();
    assert_eq!(raised["outcome"], "card_raised");
    rig.wire.0.lock().unwrap().fail_install = Some(WireError::NeverSent("not up yet".into()));
    rig.restart_with_an_older_store("cingulate", "el_1");
    rig.consent.poll_once().unwrap();
    // The first try fails, because Approvals isn't up yet.
    let began = std::time::Instant::now();
    while rig.wire.calls("consent.request").len() < 3 {
        assert!(
            began.elapsed().as_secs() < 30,
            "the card was not sent again"
        );
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    let requests = rig.wire.calls("consent.request");
    assert_eq!(requests[1], requests[0]);
    assert_eq!(requests[2], requests[0]);
    rig.wire.settle("cingulate", "el_2", Some("approve"));
    rig.consent.poll_once().unwrap();
    assert_eq!(
        rig.m().rt.flow("open").unwrap().unwrap().approved_version,
        Some(1)
    );
}

/// The reply to the second send is missing, so Basal still stores the card's
/// first id.
#[test]
fn an_answer_counts_under_the_new_id_of_a_card_that_was_sent_again() {
    let rig = Rig::with_install(true);
    direct_install(&rig, "open", false).unwrap();
    rig.m()
        .rt
        .store()
        .write(|tx| {
            tx.execute("UPDATE install_cards SET send_result='unknown'", [])?;
            Ok(())
        })
        .unwrap();
    rig.wire
        .settle_with("cingulate", "el_1", Some("approve"), |answer| {
            answer["elicitation_id"] = json!("el_2");
        });
    rig.consent.poll_once().unwrap();
    assert_eq!(
        rig.m().rt.flow("open").unwrap().unwrap().approved_version,
        Some(1)
    );
}

#[test]
fn an_old_answer_does_not_settle_a_new_card_with_the_same_attempt_number() {
    let rig = Rig::with_install(true);
    let manifest = json!({"id":"package","version":1,"purpose":"File a package card","explanation":"An old answer must not approve a new card.","trigger":{"schedule":{"interval":"1h"}}}).to_string();
    let raise = || {
        let package = rig
            .m()
            .handle(
                &Caller::Core,
                "package.register",
                json!({"manifest":manifest,"script":"return 1;"}),
            )
            .unwrap();
        let flow = direct_install(&rig, "flow", false).unwrap();
        for raised in [package, flow] {
            assert_eq!(raised["outcome"], "card_raised");
            assert_eq!(raised["attempt"], 1);
        }
    };
    let cards = || {
        rig.m()
            .rt
            .store()
            .read(|c| {
                Ok(c.prepare(
                    "SELECT state||' '||request_id FROM package_cards
                     UNION ALL SELECT state||' '||request_id FROM install_cards",
                )?
                .query_map([], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?)
            })
            .unwrap()
    };
    raise();
    rig.wire.settle("cingulate", "el_1", Some("allow"));
    rig.wire.settle("cingulate", "el_2", Some("approve"));
    // A move back or an older store leaves nothing of the first cards.
    rig.m()
        .rt
        .store()
        .write(|tx| {
            tx.execute_batch(
                "DELETE FROM install_cards; UPDATE installs SET install_id=NULL;
                 DELETE FROM package_cards;
                 UPDATE package_approvals SET attempt=NULL,install_id=NULL;",
            )?;
            Ok(())
        })
        .unwrap();
    raise();
    let requests = rig.wire.calls("consent.request");
    for (old, new) in [(0, 2), (1, 3)] {
        assert_eq!(requests[old].1["dedup_key"], requests[new].1["dedup_key"]);
    }
    rig.consent.poll_once().unwrap();
    assert_eq!(cards(), ["pending el_3", "pending el_4"]);

    rig.wire.settle("cingulate", "el_3", Some("allow"));
    rig.wire.settle("cingulate", "el_4", Some("approve"));
    rig.consent.poll_once().unwrap();
    assert_eq!(cards(), ["approved el_3", "approved el_4"]);
}

#[test]
fn an_open_decision_card_is_sent_again_after_an_older_store_was_put_back() {
    let mut rig = Rig::new();
    rig.wire.listed(true);
    rig.reenable("open");
    rig.pass();
    rig.pass();
    assert_eq!(rig.wire.calls("consent.request").len(), 1);
    rig.restart_with_an_older_store(PROVIDER, "el_1");
    rig.consent.poll_once().unwrap();
    rig.pass();
    let requests = rig.wire.calls("consent.request");
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[1], requests[0]);
    assert_eq!(rig.record("open").elicitation_id.as_deref(), Some("el_2"));
    rig.pass();
    assert_eq!(rig.wire.calls("consent.request").len(), 2);
}

/// An older store of Approvals lacks the cards that were filed after its copy
/// was made. Basal asks again for each open one, once it has read the answers.
#[test]
fn open_cards_are_sent_again_after_the_providers_store_went_back() {
    let rig = Rig::with_install(true);
    for flow in ["done", "answered", "kept", "lost"] {
        direct_install(&rig, flow, false).unwrap();
    }
    rig.reenable("paused");
    rig.pass();
    let before = rig.wire.calls("consent.request");
    assert_eq!(before.len(), 5);
    let plane = |change: &dyn Fn(&mut Plane)| {
        change(
            rig.wire
                .0
                .lock()
                .unwrap()
                .planes
                .get_mut("cingulate")
                .unwrap(),
        );
    };
    plane(&|plane| plane.cursor = 39);
    rig.wire.settle("cingulate", "el_1", Some("approve"));
    rig.consent.poll_once().unwrap();

    plane(&|plane| {
        plane.cursor = 1;
        plane.ack = 0;
        plane.answers[0].0 = 1;
        plane.cards.remove("el_4").unwrap();
        plane.cards.remove("el_5").unwrap();
    });
    rig.wire.settle("cingulate", "el_2", Some("approve"));
    rig.consent.poll_once().unwrap();
    let approved = |flow: &str| rig.m().rt.flow(flow).unwrap().unwrap().approved_version;
    assert_eq!(approved("answered"), Some(1));
    let ids = || -> Vec<String> {
        rig.m()
            .rt
            .store()
            .read(|c| {
                Ok(c.prepare(
                    "SELECT flow_id||' '||request_id FROM install_cards
                     WHERE state='pending' AND send_result='filed' ORDER BY flow_id",
                )?
                .query_map([], |row| row.get(0))?
                .collect::<rusqlite::Result<_>>()?)
            })
            .unwrap()
    };
    let began = std::time::Instant::now();
    while ids().len() < 2 {
        assert!(
            began.elapsed().as_secs() < 30,
            "the cards were not sent again"
        );
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    assert_eq!(ids(), ["kept el_3", "lost el_6"]);
    rig.pass();
    assert_eq!(rig.record("paused").elicitation_id.as_deref(), Some("el_7"));

    // Each open card went out once more, and the answered one didn't.
    let mut again = rig.wire.calls("consent.request").split_off(5);
    again.sort_by_key(|(_, request)| request["dedup_key"].to_string());
    let mut open = before[2..].to_vec();
    open.sort_by_key(|(_, request)| request["dedup_key"].to_string());
    assert_eq!(again, open);
    rig.consent.poll_once().unwrap();
    rig.pass();
    assert_eq!(rig.wire.calls("consent.request").len(), 8);
    rig.wire.settle("cingulate", "el_6", Some("approve"));
    rig.consent.poll_once().unwrap();
    assert_eq!(approved("lost"), Some(1));
}

impl Rig {
    /// Approvals starts with an older copy of its store, in which `ids` are
    /// missing. Its answer feed stands where it stood.
    fn approvals_lose(&self, ids: &[&str]) {
        let mut state = self.wire.0.lock().unwrap();
        state.starts += 1;
        let plane = state.planes.get_mut("cingulate").unwrap();
        for id in ids {
            plane.cards.remove(*id).unwrap();
        }
    }

    /// Waits until `count` card requests have gone out and each install card is
    /// confirmed again.
    fn wait_for_requests(&self, count: usize) {
        let began = std::time::Instant::now();
        let unconfirmed = || -> i64 {
            self.m()
                .rt
                .store()
                .read(|c| {
                    Ok(c.query_row(
                        "SELECT (SELECT count(*) FROM install_cards WHERE send_result<>'filed')
                              + (SELECT count(*) FROM package_cards WHERE send_result<>'filed')",
                        [],
                        |row| row.get(0),
                    )?)
                })
                .unwrap()
        };
        while self.wire.calls("consent.request").len() < count || unconfirmed() > 0 {
            assert!(
                began.elapsed().as_secs() < 30,
                "the cards were not sent again"
            );
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        assert_eq!(self.wire.calls("consent.request").len(), count);
    }
}

/// Nobody answered anything between the copy of Approvals' store and its
/// return, so the feed doesn't show that some cards are missing.
#[test]
fn cards_that_approvals_lost_are_sent_again_although_its_feed_stands_where_it_stood() {
    let rig = Rig::with_install(true);
    rig.m()
        .handle(
            &Caller::Core,
            "package.register",
            json!({"script":"return 1;","manifest":json!({"id":"package","version":1,"purpose":"File a package card","explanation":"A lost package card is asked again.","trigger":{"schedule":{"interval":"1h"}}}).to_string()}),
        )
        .unwrap();
    direct_install(&rig, "kept", false).unwrap();
    direct_install(&rig, "lost", false).unwrap();
    rig.reenable("paused");
    rig.pass();
    let before = rig.wire.calls("consent.request");
    assert_eq!(before.len(), 4);
    rig.consent.poll_once().unwrap();
    assert!(rig.wire.looked_up().is_empty(), "nothing was started again");

    rig.approvals_lose(&["el_1", "el_3", "el_4"]);
    rig.consent.poll_once().unwrap();
    assert_eq!(rig.wire.looked_up(), ["el_1", "el_2", "el_3", "el_4"]);
    rig.wait_for_requests(6);
    rig.pass();
    let mut again = rig.wire.calls("consent.request").split_off(4);
    again.sort_by_key(|(_, request)| request["dedup_key"].to_string());
    let mut lost = vec![before[0].clone(), before[2].clone(), before[3].clone()];
    lost.sort_by_key(|(_, request)| request["dedup_key"].to_string());
    assert_eq!(again, lost);

    // Each was asked for once, and the next start finds the new cards there.
    rig.consent.poll_once().unwrap();
    assert!(rig.wire.looked_up().is_empty());
    rig.approvals_lose(&[]);
    rig.consent.poll_once().unwrap();
    assert_eq!(rig.wire.looked_up(), ["el_2", "el_5", "el_6", "el_7"]);
    rig.pass();
    assert_eq!(rig.wire.calls("consent.request").len(), 7);
    let id: String = rig
        .m()
        .rt
        .store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT request_id FROM install_cards WHERE flow_id='lost'",
                [],
                |row| row.get(0),
            )?)
        })
        .unwrap();
    rig.wire.settle("cingulate", &id, Some("approve"));
    rig.consent.poll_once().unwrap();
    assert_eq!(
        rig.m().rt.flow("lost").unwrap().unwrap().approved_version,
        Some(1)
    );
}

#[test]
fn a_start_of_basal_looks_up_each_open_card_once() {
    let mut rig = Rig::with_install(true);
    direct_install(&rig, "kept", false).unwrap();
    rig.restart();
    for _ in 0..2 {
        rig.consent.poll_once().unwrap();
    }
    assert_eq!(rig.wire.looked_up(), ["el_1"]);
    assert_eq!(rig.wire.calls("consent.request").len(), 1);

    // Approvals knows that this card is over, but has deleted its answer.
    rig.restart();
    rig.wire.0.lock().unwrap().fail_get = Some(WireError::Refused {
        code: "elicitation_not_found".into(),
        message: "the card is over and its content deleted".into(),
    });
    rig.wire
        .0
        .lock()
        .unwrap()
        .planes
        .get_mut("cingulate")
        .unwrap()
        .cards
        .clear();
    rig.consent.poll_once().unwrap();
    rig.wait_for_requests(2);
    let requests = rig.wire.calls("consent.request");
    assert_eq!(requests[0], requests[1]);
}

#[test]
fn an_answer_that_comes_before_the_look_up_settles_the_card_by_the_feed_alone() {
    let mut rig = Rig::with_install(true);
    direct_install(&rig, "answered", false).unwrap();
    direct_install(&rig, "open", false).unwrap();
    rig.restart();
    rig.wire.settle("cingulate", "el_1", Some("approve"));
    rig.consent.poll_once().unwrap();
    assert_eq!(
        rig.m()
            .rt
            .flow("answered")
            .unwrap()
            .unwrap()
            .approved_version,
        Some(1)
    );
    assert_eq!(rig.wire.looked_up(), ["el_2"]);
    assert_eq!(rig.wire.calls("consent.request").len(), 2);
}

#[test]
fn cards_wait_for_the_next_return_when_approvals_does_not_answer_the_look_up() {
    for error in [
        WireError::TimedOut("no reply".into()),
        WireError::Refused {
            code: "internal".into(),
            message: "try again".into(),
        },
    ] {
        let rig = Rig::with_install(true);
        direct_install(&rig, "lost", false).unwrap();
        rig.consent.poll_once().unwrap();
        rig.approvals_lose(&["el_1"]);
        rig.wire.0.lock().unwrap().fail_get = Some(error);
        for _ in 0..3 {
            rig.consent.poll_once().unwrap();
        }
        assert_eq!(rig.wire.looked_up(), ["el_1"], "asked again in a loop");
        assert_eq!(rig.wire.calls("consent.request").len(), 1);

        rig.wire.starts_again();
        rig.consent.poll_once().unwrap();
        assert_eq!(rig.wire.looked_up(), ["el_1"]);
        rig.wait_for_requests(2);
    }
}

#[test]
fn an_approved_card_that_only_waits_for_keys_is_not_looked_up() {
    let rig = Rig::with_install(true);
    direct_install(&rig, "keys", false).unwrap();
    direct_install(&rig, "open", false).unwrap();
    rig.m()
        .rt
        .store()
        .write(|tx| {
            tx.execute(
                "UPDATE install_cards SET disposition=?1 WHERE flow_id='keys'",
                [basal_core::cards::WAITING_ON_KEYS],
            )?;
            Ok(())
        })
        .unwrap();
    rig.consent.poll_once().unwrap();
    rig.approvals_lose(&["el_1"]);
    rig.consent.poll_once().unwrap();
    assert_eq!(rig.wire.looked_up(), ["el_2"]);
    let sent: String = rig
        .m()
        .rt
        .store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT send_result||' '||request_id FROM install_cards WHERE flow_id='keys'",
                [],
                |row| row.get(0),
            )?)
        })
        .unwrap();
    assert_eq!(sent, "filed el_1");
    assert_eq!(rig.wire.calls("consent.request").len(), 2);
}

#[test]
fn install_resends_a_sending_mark_found_after_restart() {
    let mut rig = Rig::with_install(true);
    rig.wire.0.lock().unwrap().fail_install = Some(WireError::TimedOut("reply lost".into()));
    assert_eq!(
        direct_install(&rig, "vault", true).unwrap_err().code,
        "consent_unavailable"
    );
    rig.m()
        .rt
        .store()
        .write(|tx| {
            tx.execute(
                "UPDATE install_cards SET sending=1,send_result=NULL WHERE flow_id='vault'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    rig.restart();
    rig.consent.poll_once().unwrap();
    rig.wire.0.lock().unwrap().fail_install = Some(WireError::NeverSent("consent down".into()));
    assert_eq!(
        direct_install(&rig, "vault", true).unwrap_err().code,
        "consent_unavailable"
    );
    assert_eq!(rig.wire.calls("secret.request_flow_approval").len(), 1);
    assert!(rig.wire.calls("secret.revoke_flow_grants").is_empty());
    let requests = rig.wire.calls("consent.request");
    assert_eq!(requests[0], requests[1]);
    assert_eq!(direct_install(&rig, "vault", true).unwrap()["attempt"], 1);
}
