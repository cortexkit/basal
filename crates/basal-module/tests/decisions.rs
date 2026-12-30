//! Operator decision cards end to end: the module raises them on the fake
//! consent/v1 provider through `CingulateConsent`, and the provider's answers
//! come back through `consent.answers`.

mod common;
mod wire;

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use basal_core::decisions::{self, CardState};
use basal_core::{Clock, Config, Durability, Hooks, NoHooks, RateLimits, RunState};
use basal_host::catalog_snapshot::CatalogSnapshot;
use basal_host::cingulate_consent::CingulateConsent;
use basal_host::core_consent::decision_request;
use basal_host::core_host::CoreHost;
use basal_host::routing::{ModuleOpsHost, RoutingHost};
use basal_host::subc_catalog::SubcCatalog;
use basal_host::transport::{Transport, WireError};
use basal_host::{
    Catalog, Consent, DecisionAnswer, DecisionCard, DecisionContext, DecisionEvent, DecisionKind,
    DecisionOption, DecisionPath, DecisionSink, DisabledReason, SinkError, UnknownReason,
};
use basal_module::caller::Caller;
use basal_module::dryrun::DryRunConfig;
use basal_module::engine::EngineConfig;
use basal_module::module::{Hosts, Module, ModuleConfig};
use basal_module::pool::{PoolConfig, ProcessSpawner};
use basal_proto::{JsonText, Settlement};
use basal_testkit::harness::{Point, Probe};
use serde_json::{Value, json};
use wire::Fake;

const FLOW: &str = "host-flow";

/// Calls `mock.post` (a mutation without idempotency keys) and reports how
/// it ended: `ran` when it returned, otherwise the rejection's code.
const POST: &str = "try { await ops.call('mock','post',{n:1}); return 'ran'; } \
                    catch (e) { return e.data.code; }";

fn manifest() -> Value {
    json!({"id":FLOW,"version":1,"explanation":"Exercises the declared trigger and grants for a test, without additional effects.","purpose":"Post for Synapse","trigger":{"schedule":{"interval":"1h"}},"sinks":[{"agent":"SYNAPSE","digest_max":"piggyback"}],"ops":[{"module":"mock","op":"echo"},{"module":"mock","op":"post"}]})
}

/// A sink that takes nothing, attached before a module is dropped so the
/// consent adapter stops holding the dropped module's runtime (and with it
/// the store's lease).
struct Detached;
impl DecisionSink for Detached {
    fn decide(&self, _: &DecisionEvent) -> Result<(), SinkError> {
        Err(SinkError("no module is running".into()))
    }
    fn answer_on(&self, _: &DecisionPath, _: &DecisionAnswer) -> Result<(), SinkError> {
        Err(SinkError("no module is running".into()))
    }
}

/// Keeps the inventory readable until the poller reaches answer application.
/// Cutting earlier would only test the inventory read, not a failed apply.
struct CutOnAnswer(basal_core::Runtime);
impl DecisionSink for CutOnAnswer {
    fn decision_paths(&self) -> Result<Vec<DecisionPath>, SinkError> {
        self.0
            .decision_paths()
            .map_err(|e| SinkError(e.to_string()))
    }

    fn has_open_cards_on(&self, path: &DecisionPath) -> Result<bool, SinkError> {
        self.0
            .has_open_cards_on(path)
            .map_err(|e| SinkError(e.to_string()))
    }

    fn decide(&self, _: &DecisionEvent) -> Result<(), SinkError> {
        Err(SinkError("only a decision answer is expected".into()))
    }

    fn answer_on(&self, path: &DecisionPath, answer: &DecisionAnswer) -> Result<(), SinkError> {
        self.0.store().cut();
        self.0
            .answer_decision_on(path, answer)
            .map(|_| ())
            .map_err(|e| SinkError(e.to_string()))
    }
}

/// A module over one store that can be crashed and started again, against
/// the fake core and its fake consent/v1 provider.
struct Rig {
    dir: PathBuf,
    fake: Arc<Fake>,
    consent: Arc<CingulateConsent>,
    config: ModuleConfig,
    pool: PoolConfig,
    module: Option<Module>,
    /// The computer's time zone while the engine works; `None` can't be found.
    zone: Option<&'static str>,
}

impl Rig {
    fn new(tag: &str, rate: Option<RateLimits>) -> Self {
        Self::with_store_id(tag, rate, None)
    }

    fn with_store_id(tag: &str, rate: Option<RateLimits>, store_id: Option<&str>) -> Self {
        let dir = common::scratch(tag);
        let pool = PoolConfig::new(
            basal_testkit::channel::worker_binary(),
            basal_module::process::WorkerLaunch::Plain,
        );
        let mut runtime = Config {
            clock: Clock::manual(common::T0),
            install_gate: basal_core::InstallGate::Off,
            ..Default::default()
        };
        if let Some(rate) = rate {
            runtime.rate = rate;
        }
        let config = ModuleConfig {
            store_path: dir.join("basal.db"),
            durability: Durability::throwaway(),
            runtime,
            pool: pool.clone(),
            engine: EngineConfig::default(),
            dry_run: DryRunConfig::new(dir.join("dry")),
        };
        if let Some(store_id) = store_id {
            // Run IDs include the store identity, so seed it before module startup for stable vectors.
            let store = basal_core::Store::open(&config.store_path, Durability::throwaway())
                .expect("open deterministic fixture store");
            store
                .write(|tx| {
                    tx.execute("UPDATE meta SET value=?1 WHERE key='store_id'", [store_id])?;
                    Ok(())
                })
                .expect("set deterministic fixture store id");
            drop(store);
        }
        let fake = Fake::new().with_consent_provider();
        let consent = Arc::new(CingulateConsent::new(fake.clone()));
        let mut rig = Self {
            dir,
            fake,
            consent,
            config,
            pool,
            module: None,
            zone: Some("UTC"),
        };
        rig.start(Arc::new(NoHooks));
        rig
    }

    fn start(&mut self, hooks: Arc<dyn Hooks>) {
        let catalog = Arc::new(SubcCatalog::new(self.fake.clone()));
        let hosts = Hosts {
            transport: Arc::new(basal_module::unconfigured::NoWaitingTransport),
            host: Arc::new(RoutingHost::new(
                Arc::new(ModuleOpsHost::new(self.fake.clone(), catalog.clone())),
                Arc::new(CoreHost::new(self.fake.clone())),
            )),
            catalog,
            consent: self.consent.clone(),
            hooks,
        };
        let module = Module::start(
            self.config.clone(),
            hosts,
            Arc::new(ProcessSpawner::new(&self.pool)),
        )
        .expect("module starts");
        module
            .rt
            .retain_detail_for_test()
            .expect("decision replay inspection");
        self.module = Some(module);
    }

    /// Stops the module the way a crash would: nothing more is written,
    /// and the next start recovers from the store alone.
    fn crash(&mut self) {
        if let Some(module) = self.module.take() {
            module.rt.quiesce();
            module.pool.stop();
            self.consent.attach(Arc::new(Detached));
        }
    }

    fn m(&self) -> &Module {
        self.module.as_ref().expect("a running module")
    }

    fn pass(&self) {
        basal_core::schedule::spec::with_system_zone_for_test(self.zone, || self.pass_in_zone());
    }

    fn pass_in_zone(&self) {
        for _ in 0..=self.m().rt.config().unavailable_retries {
            self.m().engine.run_until_idle(50).expect("passes");
            let next = self
                .m()
                .rt
                .deferred_calls()
                .unwrap()
                .iter()
                .filter_map(|(run, _, position, at)| {
                    self.m()
                        .rt
                        .fixture_deferral(run, *position)
                        .ok()
                        .filter(|d| !d.refund_dispatch)
                        .map(|_| *at)
                })
                .min();
            let Some(at) = next else { return };
            self.m().rt.config().clock.set(at);
        }
    }

    /// Installs `script` as the operator and approves its install card.
    fn install(&self, script: &str) {
        self.install_with_manifest(script, manifest());
    }

    fn install_with_manifest(&self, script: &str, manifest: Value) {
        let version = manifest["version"].as_u64().unwrap().try_into().unwrap();
        self.m()
            .handle(
                &Caller::Operator,
                "flow.install",
                json!({"script":script,"manifest":manifest.to_string()}),
            )
            .expect("install");
        self.fake.settle_install(FLOW, version, Some("approve"));
        self.consent.poll_once().expect("apply install answer");
    }

    fn admit(&self, trigger: &str) -> Option<String> {
        self.m()
            .rt
            .admit_trigger(FLOW, trigger, JsonText::null())
            .expect("admission")
            .run_id()
            .map(str::to_owned)
    }

    /// Installs `script`, makes its first `mock.post` lose its reply, and
    /// runs it into `needs_reconcile`. Returns the run.
    fn lost_post(&self, script: &str) -> String {
        self.install(script);
        self.lose_post()
    }

    /// Runs an installed flow whose first `mock.post` loses its reply into
    /// `needs_reconcile`. Returns the run.
    fn lose_post(&self) -> String {
        self.fake.enqueue(
            "post",
            vec![Err(WireError::Unknown("the reply was lost".into()))],
        );
        let run = self.admit("one").expect("admitted");
        self.pass();
        assert_eq!(self.state(&run), RunState::NeedsReconcile);
        run
    }

    fn state(&self, run: &str) -> RunState {
        self.m().rt.run(run).unwrap().state
    }

    fn poll(&self) {
        self.consent.poll_once().expect("answers applied");
    }

    fn card(&self, key: &str) -> decisions::DecisionRecord {
        let cards: Vec<_> = self
            .m()
            .rt
            .decision_cards()
            .unwrap()
            .into_iter()
            .filter(|c| c.dedup_key == key)
            .collect();
        cards
            .last()
            .cloned()
            .unwrap_or_else(|| panic!("no decision card under {key}; found {} cards", cards.len()))
    }

    /// The audit rows written through the card with this elicitation id,
    /// as (action, run, position).
    fn audit(&self, elicitation_id: &str) -> Vec<(String, Option<String>, Option<i64>)> {
        self.m()
            .rt
            .store()
            .read(|c| {
                let mut stmt = c.prepare(
                    "SELECT action, run_id, position FROM audit WHERE elicitation_id = ?1 \
                     ORDER BY seq",
                )?;
                let rows = stmt
                    .query_map([elicitation_id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(rows)
            })
            .unwrap()
    }

    fn posts(&self) -> usize {
        self.fake.calls("post").len()
    }
}

impl Drop for Rig {
    fn drop(&mut self) {
        self.crash();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// A field of a request's typed `flow_decision` body.
fn body<'a>(request: &'a Value, field: &str) -> &'a Value {
    &request["flow_decision"][field]
}

use basal_proto::util::hex;

#[test]
fn an_unreadable_card_stops_neither_the_engine_nor_the_other_cards() {
    let rig = Rig::new("decision-unreadable-card", None);
    rig.m()
        .rt
        .store()
        .write(|tx| {
            tx.execute(
                "INSERT INTO flows(flow_id,created_at,state,disabled_by) VALUES('paused',0,'disabled',?1)",
                [basal_core::install::RUNTIME_ACTOR],
            )?;
            tx.execute(
                "INSERT INTO decision_cards(dedup_key,kind,flow_id,version,instance,card,state,created_at)
                 VALUES('unreadable','reenable','paused',1,1,'{}','open',0)",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    let run = rig.lost_post(POST);
    let card = rig.card(&decisions::reconcile_key(FLOW, &run, 0));
    assert_eq!(card.raised_revision, Some(card.revision));
    assert_eq!(rig.card("unreadable").raised_revision, None);
}

#[test]
fn restored_home_wait_answer_does_not_hold_up_a_later_page() {
    let rig = Rig::new("decision-waiting-then-unrelated", None);
    rig.install("return 1;");
    let rt = &rig.m().rt;
    let path = DecisionPath::Consent(wire::CONSENT.into());
    let rule = DecisionContext::Reenable {
        disabled_at_ms: common::T0,
        disabled_reason: DisabledReason::RunLimitSaturated,
        limit: 1,
        window_ms: 60_000,
        saturated_windows: 2,
    };
    rt.store().write(|tx| {
        tx.execute("UPDATE flows SET state='disabled',disabled_by='runtime',disabled_reason='rate' WHERE flow_id=?1", [FLOW])?;
        decisions::record_auto_disable(tx, FLOW, &rule, common::T0)?;
        // Pairing a bound open card with a wait is inconsistent: release
        // detaches the card before any wait is visible on the serving store.
        tx.execute_batch(
            "INSERT INTO flows(flow_id,owner,approved_version,state,disabled_by,disabled_reason,created_at)
               VALUES ('waiting','waiting-agent',1,'disabled','runtime','rate',1);
             INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,approval_ref,state,installed_at)
               SELECT 'waiting',version,code_hash,json_set(manifest,'$.id','waiting'),script,'waiting-agent',approval_ref,state,installed_at
               FROM installs WHERE flow_id='host-flow';
             INSERT INTO decision_cards(dedup_key,kind,flow_id,version,instance,card,state,created_at,consent_path,elicitation_id)
               SELECT 'inconsistent','reenable','waiting',version,instance,card,'open',created_at,'consent:cingulate','inconsistent-id'
               FROM decision_cards WHERE flow_id='host-flow';
             INSERT INTO meta(key,value) VALUES ('restore.home.wait:waiting-agent','fixture');",
        )?;
        Ok(())
    }).unwrap();
    rig.pass();
    let filed = rig.fake.all_decision_cards();
    assert_eq!(filed.len(), 1);
    let ordinary_key = &filed[0].1;
    let ordinary = rig
        .fake
        .answer_decision(ordinary_key, Some(decisions::REENABLE));
    let waiting = json!({"elicitation_id":"inconsistent-id","state":"answered",
        "answered_choice_id":decisions::REENABLE,"dedup_key":"inconsistent",
        "flow_decision":{"flow_id":"waiting","version":1,"decision":"reenable"}});
    let since = rt.decision_answer_cursor(&path).unwrap();
    rig.fake.enqueue(
        "consent.answers",
        vec![
            Ok(json!({"cursor":since+1,"continuation":since+1,"records":[waiting]})),
            Ok(json!({"cursor":since+2,"records":[ordinary]})),
        ],
    );
    rig.poll();
    assert_eq!(rt.decision_answer_cursor(&path).unwrap(), since + 2);
    assert!(!rt.flow("waiting").unwrap().unwrap().enabled);
    let inconsistent = rig.card("inconsistent");
    assert_eq!(inconsistent.state, CardState::Open);
    assert_eq!(inconsistent.choice, None);
    assert!(rig.audit("inconsistent-id").is_empty());
    assert_eq!(rig.card(ordinary_key).state, CardState::Applied);
    assert!(rt.flow(FLOW).unwrap().unwrap().enabled);
}

#[test]
fn a_run_in_needs_reconcile_raises_one_card_per_unknown_call_to_the_operator_only() {
    let rig = Rig::new("decision-reconcile-card", None);
    let run = rig.lost_post(POST);
    let key = decisions::reconcile_key(FLOW, &run, 0);
    let cards = rig.fake.decision_cards(&key);
    assert_eq!(cards.len(), 1, "one card for the unknown call");
    let request = &cards[0].1[0];
    let call = rig.m().rt.calls(&run).unwrap()[0].clone();
    assert_eq!(request["kind"], "flow_decision");
    assert_eq!(
        request["options"],
        json!([
            {"id":"not_applied","label":"Send the call again","effect":"choose"},
            {"id":"applied","label":"Continue as applied","effect":"choose"},
            {"id":"cancel","label":"Cancel the run","effect":"choose"},
            {"id":"leave","label":"Leave it unresolved","effect":"decline"}
        ])
    );
    assert_eq!(request["default"], "leave");
    assert_eq!(request["dedup_key"], key);
    assert_eq!(request["scope"], json!({"flow_id":FLOW}));
    assert_eq!(request["target"], json!({"kind":"flow","label":FLOW}));
    // The typed body core writes the card's facts from; basal renders the
    // relevant fields as plain text and omits Step because this card has none.
    assert_eq!(
        request["flow_decision"],
        json!({"flow_id":FLOW,"version":1,"decision":"reconcile","run_id":run,
            "run_admitted_at_ms":common::T0,"call_key":call.idempotency_key,"op":"mock.post",
            "attempts":1,"unknown_reason":"connection_lost"})
    );
    assert_eq!(
        request["facts"],
        json!([
            {"label":"Run","value":"2026-05-01 00:00 UTC"},
            {"label":"Call in doubt","value":"mock.post, attempt 1"},
            {"label":"Why unknown","value":"The connection closed before a reply came."}
        ])
    );
    for absent in [
        "session_ref",
        "parent_session_ref",
        "author",
        "subject",
        "preview",
    ] {
        assert!(request.get(absent).is_none(), "{absent} in {request}");
    }
    assert_eq!(
        request["prompt"],
        format!(
            "{FLOW} sent a call to Mock Service (post) at 2026-05-01 00:00 UTC, and then \
             the connection closed before a reply came. Automations can't tell whether it took effect."
        )
    );
    assert_eq!(request["args_digest"], hex(&call.args_digest.0));
    // The typed context the card is built from, as stored.
    let record = rig.card(&key);
    assert_eq!(
        record.context().unwrap(),
        DecisionContext::Reconcile {
            run_id: run.clone(),
            run_admitted_at_ms: common::T0,
            step: None,
            call_key: call.idempotency_key.clone(),
            op: "mock.post".into(),
            attempts: 1,
            unknown_reason: UnknownReason::ConnectionLost,
        }
    );
    let card = rig.card(&key);
    assert_eq!(card.elicitation_id.as_deref(), Some(cards[0].0.as_str()));
    assert_eq!(card.state, CardState::Open);
    // Later passes find the card raised and send nothing more.
    rig.pass();
    rig.pass();
    assert_eq!(rig.fake.decision_cards(&key)[0].1.len(), 1);
    assert_eq!(rig.fake.all_decision_cards().len(), 1);
}

#[test]
fn a_cards_times_are_in_the_computers_zone() {
    for (zone, shown) in [
        (Some("Europe/Madrid"), "2026-05-01 02:00 CEST"),
        (Some("Europe/Istanbul"), "2026-05-01 03:00 +03"),
        (None, "2026-05-01 00:00 UTC"),
    ] {
        let mut rig = Rig::new("decision-local-time", None);
        rig.zone = zone;
        let run = rig.lost_post(POST);
        let cards = rig
            .fake
            .decision_cards(&decisions::reconcile_key(FLOW, &run, 0));
        let request = &cards[0].1[0];
        let prompt = request["prompt"].as_str().unwrap();
        assert!(
            prompt.contains(&format!(" at {shown}, and then ")),
            "{prompt}"
        );
        assert_eq!(request["facts"][0], json!({"label":"Run","value":shown}));
        // The typed body keeps the moment itself.
        assert_eq!(body(request, "run_admitted_at_ms"), common::T0);
    }
}

/// A person knows an automation by the name on the Flows page, not by its id.
#[test]
fn a_card_calls_the_flow_by_the_name_that_the_apps_show() {
    let rig = Rig::new("decision-shown-name", None);
    let mut titled = manifest();
    titled["title"] = json!("Weekly report");
    rig.install_with_manifest(POST, titled);
    let run = rig.lose_post();
    let cards = rig
        .fake
        .decision_cards(&decisions::reconcile_key(FLOW, &run, 0));
    let request = &cards[0].1[0];
    assert_eq!(
        request["title"],
        "A run of Weekly report may not have finished"
    );
    let prompt = request["prompt"].as_str().unwrap();
    assert!(
        prompt.starts_with("Weekly report sent a call to "),
        "{prompt}"
    );
    assert!(!prompt.contains(FLOW), "{prompt}");
    // What identifies the flow is still its id.
    assert_eq!(request["scope"], json!({"flow_id":FLOW}));
}

#[test]
fn each_reconcile_option_and_the_default_on_expiry_apply_through_the_journaled_path() {
    for (choice, state, result, posts, card_state, action) in [
        (
            Some("leave"),
            RunState::NeedsReconcile,
            None,
            1,
            CardState::Declined,
            "decision.declined",
        ),
        (
            None,
            RunState::NeedsReconcile,
            None,
            1,
            CardState::Expired,
            "decision.expired",
        ),
        (
            Some("not_applied"),
            RunState::Succeeded,
            Some("\"ran\""),
            2,
            CardState::Applied,
            "reconcile.not_applied",
        ),
        (
            Some("applied"),
            RunState::Succeeded,
            Some("\"reconciled_as_applied\""),
            1,
            CardState::Applied,
            "reconcile.applied",
        ),
        (
            Some("cancel"),
            RunState::Cancelled,
            None,
            1,
            CardState::Applied,
            "reconcile.cancel",
        ),
    ] {
        let rig = Rig::new("decision-reconcile-option", None);
        let run = rig.lost_post(POST);
        let key = decisions::reconcile_key(FLOW, &run, 0);
        let answer = rig.fake.answer_decision(&key, choice);
        rig.poll();
        rig.pass();
        let done = rig.m().rt.run(&run).unwrap();
        assert_eq!(done.state, state, "{choice:?}: {done:?}");
        assert_eq!(done.result.as_deref(), result, "{choice:?}");
        assert_eq!(rig.posts(), posts, "{choice:?}");
        let card = rig.card(&key);
        assert_eq!(card.state, card_state, "{choice:?}");
        assert_eq!(card.choice.as_deref(), choice);
        let elicitation = answer["elicitation_id"].as_str().unwrap();
        assert_eq!(
            rig.audit(elicitation),
            vec![(action.to_owned(), Some(run.clone()), Some(0))],
            "{choice:?}"
        );
        // The default leaves the decision where it was, and no second card
        // is raised for it.
        rig.pass();
        assert_eq!(rig.fake.all_decision_cards().len(), 1, "{choice:?}");
        // Nothing is executed for these cards, so basal reports nothing.
        assert!(rig.fake.calls("consent.report_execution").is_empty());
    }
}

/// Each place an outcome becomes unknown records its one reason, which
/// the card then shows.
#[test]
fn each_unknown_site_records_its_reason_and_the_card_shows_it() {
    // An op without idempotency keys is sent once; the transport's failure
    // names the reason.
    for (failure, reason) in [
        (
            WireError::Unknown("consumer closed while request was pending".into()),
            UnknownReason::ConnectionLost,
        ),
        (
            WireError::TimedOut("request on channel 2 timed out at its deadline".into()),
            UnknownReason::ReplyTimeout,
        ),
        (
            WireError::Unreadable("expected value at line 1 column 1".into()),
            UnknownReason::ReplyUnreadable,
        ),
    ] {
        let rig = Rig::new("decision-reason", None);
        rig.install(POST);
        rig.fake.enqueue("post", vec![Err(failure)]);
        let run = rig.admit("one").unwrap();
        rig.pass();
        assert_eq!(rig.state(&run), RunState::NeedsReconcile);
        assert_eq!(rig.m().rt.unknown_reason(&run, 0).unwrap(), Some(reason));
        let key = decisions::reconcile_key(FLOW, &run, 0);
        let request = &rig.fake.decision_cards(&key)[0].1[0];
        assert_eq!(body(request, "unknown_reason"), reason.as_str());
    }

    // A digest write honours idempotency keys: it is sent again on every
    // ambiguous failure, and unknown once the retries run out.
    let rig = Rig::new("decision-reason-retries", None);
    rig.install("await sink.digest('SYNAPSE',{title:'x',body:'y'},'piggyback'); return 1;");
    let retries = rig.m().rt.config().unavailable_retries as usize;
    rig.fake.enqueue(
        "sink.digest",
        (0..=retries)
            .map(|_| Err(WireError::Unknown("lost".into())))
            .collect(),
    );
    let run = rig.admit("one").unwrap();
    rig.pass();
    assert_eq!(rig.state(&run), RunState::NeedsReconcile);
    assert_eq!(rig.fake.calls("sink.digest").len(), retries + 1);
    assert_eq!(
        rig.m().rt.unknown_reason(&run, 0).unwrap(),
        Some(UnknownReason::RetriesExhausted)
    );
    let request = &rig
        .fake
        .decision_cards(&decisions::reconcile_key(FLOW, &run, 0))[0]
        .1[0];
    assert_eq!(body(request, "op"), "prefrontal.sink.digest");
    // Every transport send needs its own durable authorization record and
    // increments the attempt count.
    assert_eq!(body(request, "attempts"), retries + 1);

    // basal stops after sending and before saving the reply: the restart
    // finds the call sent with nothing recorded.
    let mut rig = Rig::new("decision-reason-restart", None);
    rig.install(POST);
    rig.crash();
    let probe = Arc::new(Probe::crash_at(
        Point::parse("DriverDispatched { position: 0 }#1").unwrap(),
    ));
    rig.start(probe.clone());
    let run = rig.admit("one").unwrap();
    assert!(rig.m().engine.run_until_idle(50).is_err());
    assert!(probe.fired());
    rig.crash();
    rig.start(Arc::new(NoHooks));
    rig.pass();
    assert_eq!(rig.state(&run), RunState::NeedsReconcile);
    assert_eq!(
        rig.m().rt.unknown_reason(&run, 0).unwrap(),
        Some(UnknownReason::BasalRestarted)
    );
    let request = &rig
        .fake
        .decision_cards(&decisions::reconcile_key(FLOW, &run, 0))[0]
        .1[0];
    assert_eq!(
        request["prompt"],
        format!(
            "{FLOW} sent a call to Mock Service (post) at 2026-05-01 00:00 UTC, and then \
             Automations restarted before the reply was saved. Automations can't tell whether it took effect."
        )
    );
}

/// The provider answers an expired card with state `expired` and the card's default
/// id as its choice. basal reads every expiry as the decline, whatever id
/// it names: nothing happens and the decision stays visible.
#[test]
fn an_expiry_is_the_decline_whatever_choice_it_names() {
    let rig = Rig::new("decision-expiry", None);
    let run = rig.lost_post(POST);
    let key = decisions::reconcile_key(FLOW, &run, 0);
    let mut expired = rig.fake.answer_decision(&key, None);
    assert_eq!(expired["state"], "expired");
    assert_eq!(
        expired["answered_choice_id"], "leave",
        "the provider names the default"
    );
    // Even an expiry that named an action would change nothing.
    rig.fake.decisions.lock().unwrap().answers.clear();
    expired["answered_choice_id"] = json!("applied");
    rig.fake.deliver(expired);
    rig.poll();
    rig.pass();
    assert_eq!(rig.state(&run), RunState::NeedsReconcile);
    assert_eq!(rig.posts(), 1);
    let card = rig.card(&key);
    assert_eq!((card.state, card.choice), (CardState::Expired, None));
    let health = rig.m().rt.flow_health().unwrap();
    assert!(
        health
            .iter()
            .any(|f| f.flow_id == FLOW && f.needs_reconcile.contains(&run)),
        "the decision stays visible"
    );
}

const DAY: i64 = basal_host::core_consent::DECISION_EXPIRES_IN_MS as i64;

impl Rig {
    /// Lists prefrontal in the catalog, able to read a notice about a run that
    /// ended without a decision.
    fn list_undecided_notices(&self) {
        self.fake.catalog.lock().unwrap()["modules"]
            .as_array_mut()
            .unwrap()
            .push(json!({"module_id":"prefrontal","capabilities":{"provides":["flow-owner-notice-undecided/v1"]},"roles":[],"control_ops":[]}));
    }

    fn set_clock(&self, ms: i64) {
        self.m().rt.config().clock.set(ms);
    }

    fn settle(&self, run: &str, choice: Option<&str>) -> String {
        let key = decisions::reconcile_key(FLOW, run, 0);
        self.fake.answer_decision(&key, choice);
        self.poll();
        self.pass();
        assert_eq!(self.state(run), RunState::NeedsReconcile);
        key
    }

    /// Waits for the end of `run`, which a thread of its own commits.
    fn ends(&self, run: &str) -> basal_core::Run {
        basal_testkit::harness::wait_until(
            std::time::Instant::now() + Duration::from_secs(20),
            "the run's end",
            || self.state(run) != RunState::NeedsReconcile,
        )
        .unwrap();
        self.m().rt.run(run).unwrap()
    }

    fn rows(&self, sql: &str) -> Vec<String> {
        self.m()
            .rt
            .store()
            .read(|c| {
                Ok(c.prepare(sql)?
                    .query_map([], |r| r.get(0))?
                    .collect::<rusqlite::Result<_>>()?)
            })
            .unwrap()
    }

    fn notices(&self) -> Vec<Value> {
        self.rows("SELECT body FROM outbox WHERE kind='flow.owner_notice' ORDER BY seq")
            .iter()
            .map(|body| serde_json::from_str(body).unwrap())
            .collect()
    }
}

#[test]
fn a_run_nobody_decides_about_ends_after_the_day_and_the_next_ones_start() {
    for (choice, card_state) in [
        (None, CardState::Expired),
        (Some("leave"), CardState::Declined),
    ] {
        let rig = Rig::new("undecided-end", None);
        rig.list_undecided_notices();
        let run = rig.lost_post(POST);
        let key = rig.settle(&run, choice);
        let waiting = rig.admit("two").expect("admitted behind the first run");

        // The engine sleeps until the next due schedule or the end of the day.
        rig.set_clock(common::T0 + DAY - 1);
        rig.pass();
        assert_eq!(rig.state(&run), RunState::NeedsReconcile, "{choice:?}");
        assert_eq!(rig.state(&waiting), RunState::Pending);
        assert_eq!(
            rig.m().rt.next_flow_wake_at(None).unwrap(),
            Some(common::T0 + DAY),
            "{choice:?}"
        );

        rig.set_clock(common::T0 + DAY);
        rig.pass();
        let ended = rig.ends(&run);
        assert_eq!(ended.state, RunState::Cancelled);
        assert_eq!(ended.error_kind.as_deref(), Some("undecided"));
        assert_eq!(
            ended.error_detail.as_deref(),
            Some(
                "Nobody decided within a day whether an interrupted change took effect, so this run ended. Its next run starts at the usual time."
            )
        );
        rig.pass();
        assert_eq!(rig.state(&waiting), RunState::Succeeded);
        let scheduled =
            "SELECT run_id FROM run_history WHERE trigger_kind='schedule' AND state='succeeded'";
        assert!(!rig.rows(scheduled).is_empty(), "scheduled runs go on");

        // Only the later runs called the module again.
        let calls = rig.m().rt.fixture_calls(&run).unwrap();
        assert_eq!((calls.len(), calls[0].attempts), (1, 1));
        let finished = rig.rows("SELECT run_id FROM run_history WHERE state='succeeded'");
        assert_eq!(rig.posts(), 1 + finished.len());

        assert_eq!(rig.card(&key).state, card_state);
        assert_eq!(
            rig.fake.all_decision_cards().len(),
            1,
            "nobody is asked again"
        );
        assert!(
            rig.rows("SELECT run_id FROM obligations WHERE state<>'settled'")
                .is_empty()
        );
        assert_eq!(
            rig.rows("SELECT actor FROM audit WHERE action='reconcile.undecided'"),
            ["basal"]
        );
        let health = rig.m().rt.flow_health().unwrap();
        let health = health.iter().find(|f| f.flow_id == FLOW).unwrap();
        assert_eq!(health.consecutive_failures, 0);
        assert!(health.needs_reconcile.is_empty());
        assert_eq!(
            rig.notices(),
            [json!({
                "notice_id": format!("{FLOW}:{}:undecided", common::T0 + DAY), "flow_id": FLOW,
                "owner": {"kind":"operator"}, "version": 1, "kind": "undecided",
                "consecutive_failures": 0, "error_kind": "undecided", "phase": null,
                "failing_since_ms": null, "run_id": run, "at_ms": common::T0 + DAY,
            })]
        );
    }
}

#[test]
fn an_open_card_keeps_its_run_waiting_however_long_it_takes() {
    let rig = Rig::new("undecided-open", None);
    let run = rig.lost_post(POST);
    rig.set_clock(common::T0 + 3 * DAY);
    rig.pass();
    assert_eq!(rig.state(&run), RunState::NeedsReconcile);
    let key = decisions::reconcile_key(FLOW, &run, 0);
    assert_eq!(rig.card(&key).state, CardState::Open);
    // The day has long passed, so the expiry itself ends the run.
    rig.fake.answer_decision(&key, None);
    rig.poll();
    rig.pass();
    assert_eq!(rig.ends(&run).error_kind.as_deref(), Some("undecided"));
    // Prefrontal can't read this notice yet.
    assert!(rig.notices().is_empty());
}

#[test]
fn an_undecided_run_ends_once_whenever_basal_restarts() {
    // Between the settled card and the end, long after the day is over, a
    // single pass ends the run.
    let mut rig = Rig::new("undecided-restart", None);
    rig.list_undecided_notices();
    let run = rig.lost_post(POST);
    rig.settle(&run, None);
    rig.crash();
    rig.config.runtime.clock.set(common::T0 + 5 * DAY);
    rig.start(Arc::new(NoHooks));
    assert_eq!(rig.state(&run), RunState::NeedsReconcile);
    rig.m().engine.pass().unwrap();
    assert_eq!(rig.ends(&run).error_kind.as_deref(), Some("undecided"));
    assert_eq!(rig.notices().len(), 1);

    // Between the recorded cancellation and the end, and right after the end.
    for point in ["RunStoreBuilt#1", "RunStoreCommitted#1"] {
        let mut rig = Rig::new("undecided-crash", None);
        rig.list_undecided_notices();
        let run = rig.lost_post(POST);
        rig.settle(&run, None);
        rig.crash();
        let probe = Arc::new(Probe::crash_at(Point::parse(point).unwrap()));
        rig.config.runtime.clock.set(common::T0 + DAY);
        rig.start(probe.clone());
        // The crash can already show in the pass that started the end.
        let _ = rig.m().engine.pass();
        for _ in 0..2_000 {
            if probe.fired() {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(probe.fired(), "{point}");
        rig.crash();
        rig.start(Arc::new(NoHooks));
        rig.m().engine.pass().unwrap();
        let ended = rig.ends(&run);
        assert_eq!(ended.error_kind.as_deref(), Some("undecided"), "{point}");
        rig.pass();
        let notices = rig.notices();
        assert_eq!(notices.len(), 1, "{point}: {notices:?}");
        assert_eq!(notices[0]["run_id"], run);
        assert_eq!(
            rig.rows("SELECT action FROM audit WHERE action='reconcile.undecided'")
                .len(),
            1,
            "{point}"
        );
        assert_eq!(rig.m().rt.fixture_calls(&run).unwrap()[0].attempts, 1);
    }
}

#[test]
fn an_undecided_run_settles_its_other_unknown_call_and_withdraws_its_card() {
    let rig = Rig::new("undecided-two-calls", None);
    rig.install(
        "const r = await Promise.allSettled([ops.call('mock','post',{n:1}), \
         ops.call('mock','post',{n:2})]); return r.map(x => x.status);",
    );
    *rig.fake.post_barrier.lock().unwrap() = Some(Arc::new(std::sync::Barrier::new(2)));
    let lost = || Err(WireError::Unknown("lost".into()));
    rig.fake.enqueue("post", vec![lost(), lost()]);
    let run = rig.admit("two").unwrap();
    rig.pass();
    *rig.fake.post_barrier.lock().unwrap() = None;
    // The second reply can land after the activation has ended.
    rig.m().rt.quiesce();
    rig.pass();
    assert_eq!(rig.fake.all_decision_cards().len(), 2);
    let first = rig.settle(&run, None);
    let second = decisions::reconcile_key(FLOW, &run, 1);
    assert_eq!(rig.card(&second).state, CardState::Open);

    rig.set_clock(common::T0 + DAY);
    rig.pass();
    assert_eq!(rig.ends(&run).error_kind.as_deref(), Some("undecided"));
    assert_eq!(rig.card(&first).state, CardState::Expired);
    rig.pass();
    assert_eq!(rig.card(&second).state, CardState::Stale);
    assert!(rig.m().rt.decision_withdrawals_on().unwrap().is_empty());
    assert_eq!(
        rig.fake.calls_to(wire::CONSENT, "consent.withdraw").len(),
        1
    );
    assert!(rig.fake.decisions.lock().unwrap().open.is_empty());
    assert_eq!(rig.fake.all_decision_cards().len(), 2);
    assert!(
        rig.rows("SELECT run_id FROM obligations WHERE state<>'settled'")
            .is_empty()
    );
}

#[test]
fn a_duplicate_answer_changes_nothing() {
    for choice in ["not_applied", "leave"] {
        let rig = Rig::new("decision-duplicate", None);
        let run = rig.lost_post(POST);
        let key = decisions::reconcile_key(FLOW, &run, 0);
        let answer = rig.fake.answer_decision(&key, Some(choice));
        // A lost acknowledgement leaves retry debt even after this answer
        // closes the last card. The next poll must fetch the redelivered page.
        rig.fake.enqueue(
            "consent.ack",
            vec![Err(WireError::NeverSent(
                "the acknowledgement was lost".into(),
            ))],
        );
        assert!(rig.consent.poll_once().is_err());
        assert_ne!(rig.card(&key).state, CardState::Open);
        rig.pass();
        let posts = rig.posts();
        let before = rig.m().rt.run(&run).unwrap();
        rig.fake.deliver(answer.clone());
        rig.fake.deliver(answer.clone());
        let pages = rig.fake.calls("consent.answers").len();
        let acks = rig.fake.calls("consent.ack").len();
        rig.poll();
        assert_eq!(rig.fake.calls("consent.answers").len(), pages + 1);
        // The durable cursor's lost acknowledgement is sent again first, then
        // the redelivered page's.
        assert_eq!(rig.fake.calls("consent.ack").len(), acks + 2);
        rig.pass();
        assert_eq!(rig.posts(), posts, "{choice}");
        assert_eq!(rig.m().rt.run(&run).unwrap().state, before.state);
        let elicitation = answer["elicitation_id"].as_str().unwrap();
        assert_eq!(rig.audit(elicitation).len(), 1, "{choice}: applied once");
        assert!(rig.fake.calls("consent.ack").len() >= 2);
    }
}

#[test]
fn an_answer_after_the_decision_was_settled_another_way_is_stale() {
    // The operator reconciled the call with flow.reconcile first.
    let rig = Rig::new("decision-stale-op", None);
    let run = rig.lost_post(POST);
    let key = decisions::reconcile_key(FLOW, &run, 0);
    rig.m()
        .handle(
            &Caller::Operator,
            "flow.reconcile",
            json!({"run_id":run,"position":0,"resolution":"not_applied"}),
        )
        .unwrap();
    rig.pass();
    assert_eq!(rig.state(&run), RunState::Succeeded);
    let answer = rig.fake.answer_decision(&key, Some("applied"));
    rig.poll();
    rig.pass();
    let done = rig.m().rt.run(&run).unwrap();
    assert_eq!(done.result.as_deref(), Some("\"ran\""));
    assert_eq!(rig.posts(), 2);
    assert_eq!(rig.card(&key).state, CardState::Stale);
    let elicitation = answer["elicitation_id"].as_str().unwrap();
    assert_eq!(
        rig.audit(elicitation),
        vec![("decision.stale".to_owned(), Some(run.clone()), Some(0))]
    );
    assert_eq!(rig.fake.all_decision_cards().len(), 1);

    // The run was cancelled.
    let rig = Rig::new("decision-stale-cancel", None);
    let run = rig.lost_post(POST);
    let key = decisions::reconcile_key(FLOW, &run, 0);
    rig.m().rt.cancel(&run, "operator").unwrap();
    rig.fake.answer_decision(&key, Some("not_applied"));
    rig.poll();
    rig.pass();
    assert_eq!(rig.state(&run), RunState::Cancelled);
    assert_eq!(rig.posts(), 1);
    assert_eq!(rig.card(&key).state, CardState::Stale);
}

#[test]
fn a_changed_decision_updates_its_card_and_another_unknown_call_gets_its_own() {
    let rig = Rig::new("decision-update", None);
    let run = rig.lost_post(POST);
    let key = decisions::reconcile_key(FLOW, &run, 0);
    // The operator sends the call again with flow.reconcile and it is lost
    // again: the same call needs a new decision, and the card still open
    // in core is updated to show it.
    rig.fake.enqueue(
        "post",
        vec![Err(WireError::TimedOut("no reply this time".into()))],
    );
    rig.m()
        .handle(
            &Caller::Operator,
            "flow.reconcile",
            json!({"run_id":run,"position":0,"resolution":"not_applied"}),
        )
        .unwrap();
    rig.pass();
    rig.m().rt.quiesce();
    rig.pass();
    assert_eq!(rig.state(&run), RunState::NeedsReconcile);
    let cards = rig.fake.decision_cards(&key);
    assert_eq!(cards.len(), 1, "one card, updated");
    let requests = &cards[0].1;
    assert_eq!(requests.len(), 2, "raised again under its key");
    assert_eq!(body(&requests[1], "attempts"), 2);
    assert_eq!(body(&requests[1], "unknown_reason"), "reply_timeout");
    let card = rig.card(&key);
    assert_eq!((card.revision, card.raised_revision), (2, Some(2)));
    // The answer decides the call as it is now.
    rig.fake.answer_decision(&key, Some("applied"));
    rig.poll();
    rig.pass();
    let done = rig.m().rt.run(&run).unwrap();
    assert_eq!(done.result.as_deref(), Some("\"reconciled_as_applied\""));

    // Two calls lost in one run: each is decided on its own card.
    let rig = Rig::new("decision-two-calls", None);
    rig.install(
        "const r = await Promise.allSettled([ops.call('mock','post',{n:1}), \
         ops.call('mock','post',{n:2})]); return r.map(x => x.status);",
    );
    // Both requests must reach the host before the first unknown reply can
    // end the activation. Promise.allSettled alone does not ensure that.
    *rig.fake.post_barrier.lock().unwrap() = Some(Arc::new(std::sync::Barrier::new(2)));
    rig.fake.enqueue(
        "post",
        vec![
            Err(WireError::Unknown("lost".into())),
            Err(WireError::Unknown("lost".into())),
        ],
    );
    let run = rig.admit("two").unwrap();
    rig.pass();
    rig.m().rt.quiesce();
    rig.pass();
    assert_eq!(rig.state(&run), RunState::NeedsReconcile);
    assert_eq!(rig.posts(), 2);
    for position in [0, 1] {
        assert_eq!(
            rig.m().rt.unknown_reason(&run, position).unwrap(),
            Some(UnknownReason::ConnectionLost)
        );
        assert_eq!(
            rig.fake
                .decision_cards(&decisions::reconcile_key(FLOW, &run, position))
                .len(),
            1,
            "position {position}"
        );
    }
    assert_eq!(rig.fake.all_decision_cards().len(), 2);
}

#[test]
fn a_crash_between_the_intent_and_core_accepting_still_shows_exactly_one_card() {
    // The provider never received the request.
    let mut rig = Rig::new("decision-crash-unsent", None);
    rig.install(POST);
    rig.fake.enqueue(
        "consent.request",
        vec![Err(WireError::NeverSent("the socket closed".into()))],
    );
    let run = rig.lose_post();
    let key = decisions::reconcile_key(FLOW, &run, 0);
    assert!(rig.fake.decision_cards(&key).is_empty());
    let intent = rig.card(&key);
    assert_eq!(intent.raised_revision, None, "the intent is durable");
    rig.crash();
    rig.start(Arc::new(NoHooks));
    rig.poll();
    rig.pass();
    let cards = rig.fake.decision_cards(&key);
    assert_eq!(cards.len(), 1);
    assert_eq!(
        rig.card(&key).elicitation_id.as_deref(),
        Some(cards[0].0.as_str())
    );

    // The provider accepted the card and the reply was lost.
    let mut rig = Rig::new("decision-crash-accepted", None);
    rig.fake.decisions.lock().unwrap().lose_replies = 1;
    let run = rig.lost_post(POST);
    let key = decisions::reconcile_key(FLOW, &run, 0);
    assert_eq!(rig.card(&key).raised_revision, None);
    rig.crash();
    rig.start(Arc::new(NoHooks));
    rig.poll();
    rig.pass();
    let cards = rig.fake.decision_cards(&key);
    assert_eq!(cards.len(), 1, "the provider's dedup key shows one card");
    assert_eq!(cards[0].1.len(), 2, "raised once more after the restart");
    assert_eq!(
        rig.card(&key).elicitation_id.as_deref(),
        Some(cards[0].0.as_str())
    );
    assert_eq!(rig.fake.all_decision_cards().len(), 1);
}

#[test]
fn a_crash_between_receiving_an_answer_and_applying_it_applies_it_exactly_once() {
    let mut rig = Rig::new("decision-crash-answer", None);
    let run = rig.lost_post(POST);
    let key = decisions::reconcile_key(FLOW, &run, 0);
    let answer = rig.fake.answer_decision(&key, Some("not_applied"));
    let acks = rig.fake.calls("consent.ack").len();
    let pages = rig.fake.calls("consent.answers").len();
    // The store fails under the answer: nothing is recorded, and the page
    // is not acknowledged, so core keeps the answer.
    rig.consent
        .attach(Arc::new(CutOnAnswer(rig.m().rt.clone())));
    let error = rig.consent.poll_once().unwrap_err();
    assert!(error.to_string().contains("applying the answer"), "{error}");
    assert!(
        rig.m().rt.store().is_cut(),
        "answer application was reached"
    );
    assert_eq!(rig.fake.calls("consent.answers").len(), pages + 1);
    assert_eq!(rig.fake.calls("consent.ack").len(), acks);
    rig.crash();
    rig.start(Arc::new(NoHooks));
    assert_eq!(rig.card(&key).state, CardState::Open);
    // Keep retry debt after applying the answer so a duplicate page is
    // actually read, even though no card remains open.
    rig.fake.enqueue(
        "consent.ack",
        vec![Err(WireError::NeverSent(
            "the acknowledgement was lost".into(),
        ))],
    );
    assert!(rig.consent.poll_once().is_err());
    assert_eq!(rig.card(&key).state, CardState::Applied);
    rig.pass();
    // The provider delivering the same page again changes nothing.
    rig.fake.deliver(answer.clone());
    let pages = rig.fake.calls("consent.answers").len();
    rig.poll();
    assert_eq!(rig.fake.calls("consent.answers").len(), pages + 1);
    rig.pass();
    assert_eq!(rig.state(&run), RunState::Succeeded);
    assert_eq!(rig.posts(), 2, "sent again exactly once");
    let elicitation = answer["elicitation_id"].as_str().unwrap();
    assert_eq!(
        rig.audit(elicitation),
        vec![("reconcile.not_applied".to_owned(), Some(run), Some(0))]
    );
    assert_eq!(rig.card(&key).state, CardState::Applied);
}

#[test]
fn reconciled_as_applied_is_journaled_and_replays_the_same_rejection() {
    let script = "let r; try { await ops.call('mock','post',{n:1}); r = 'ran'; } \
                  catch (e) { r = e.data.code; } \
                  const t = await ops.call('mock','echo',{r}); return [r, t.r];";
    let expected = r#"{"code":"reconciled_as_applied","message":"the operator reconciled this call as applied; its result was not observed"}"#;
    let mut rig = Rig::new("decision-replay", None);
    let run = rig.lost_post(script);
    let key = decisions::reconcile_key(FLOW, &run, 0);
    // The activation that continues the run crashes once the echo after
    // the released rejection is answered, so the next start replays the
    // run from the top over the recorded rejection.
    rig.crash();
    let probe = Arc::new(Probe::crash_at(
        Point::parse("DriverDispatched { position: 1 }#1").unwrap(),
    ));
    rig.start(probe.clone());
    rig.fake.answer_decision(&key, Some("applied"));
    rig.poll();
    assert!(rig.m().engine.run_until_idle(50).is_err());
    assert!(probe.fired());
    rig.crash();
    rig.start(Arc::new(NoHooks));
    let recorded = rig.m().rt.calls(&run).unwrap()[0].outcome.clone();
    assert!(recorded.is_some(), "released before the crash");
    rig.pass();
    let done = rig.m().rt.run(&run).unwrap();
    assert_eq!(done.state, RunState::Succeeded, "{done:?}");
    assert_eq!(
        done.result.as_deref(),
        Some("[\"reconciled_as_applied\",\"reconciled_as_applied\"]")
    );
    assert_eq!(rig.posts(), 1, "the call itself is never sent again");
    assert_eq!(rig.fake.calls("echo").len(), 2, "the run was replayed");
    let outcome = rig.m().rt.calls(&run).unwrap()[0].outcome.clone().unwrap();
    assert_eq!(
        Some(outcome.clone()),
        recorded,
        "the same release, replayed"
    );
    assert_eq!(outcome.settlement, Settlement::Rejected);
    assert_eq!(outcome.value.as_str(), expected);
    assert_eq!(outcome.delivery_order, 0);
}

/// Rate limits allowing one admission per 60-second window, so a flow's
/// second admission in a window is refused, and that one saturated window
/// disables the flow.
fn tight() -> RateLimits {
    RateLimits {
        window: Duration::from_secs(60),
        max_runs: 1,
        max_dispatches: 600,
        saturated_windows_to_disable: 1,
    }
}

fn auto_disabled(tag: &str) -> Rig {
    let rig = Rig::new(tag, Some(tight()));
    rig.install("return 1;");
    rig.admit("first").expect("the first run is admitted");
    assert!(rig.admit("second").is_none(), "the second is refused");
    assert!(!rig.m().rt.flow(FLOW).unwrap().unwrap().enabled);
    rig.pass();
    rig
}

/// Exceeds the call budget during a run so the engine records a re-enable
/// card for a dispatch-limit auto-disable, rather than a run-limit one.
fn dispatch_disabled(tag: &str, store_id: &str) -> Rig {
    let mut rate = tight();
    rate.max_runs = 10;
    rate.max_dispatches = 1;
    let rig = Rig::with_store_id(tag, Some(rate), Some(store_id));
    rig.install(
        "await ops.call('mock','echo',{n:1}); await ops.call('mock','echo',{n:2}); return 1;",
    );
    rig.admit("dispatch-limit")
        .expect("run admitted before call limit");
    rig.pass();
    assert!(
        !rig.m().rt.flow(FLOW).unwrap().unwrap().enabled,
        "the dispatch limit disables the flow"
    );
    rig
}

#[test]
fn an_auto_disabled_flow_raises_one_reenable_card_and_each_option_applies() {
    let key = decisions::reenable_key(FLOW, 1);
    let rig = auto_disabled("decision-reenable-card");
    let cards = rig.fake.decision_cards(&key);
    assert_eq!(cards.len(), 1);
    let request = &cards[0].1[0];
    assert_eq!(
        request["options"],
        json!([
            {"id":"reenable","label":"Re-enable the automation","effect":"choose"},
            {"id":"keep","label":"Keep disabled","effect":"decline"}
        ])
    );
    assert_eq!(request["default"], "keep");
    assert_eq!(
        request["flow_decision"],
        json!({"flow_id":FLOW,"version":1,"decision":"reenable","disabled_at_ms":common::T0,
            "disabled_reason":"run_limit_saturated","limit":1,"window_ms":60_000,
            "saturated_windows":1})
    );
    assert_eq!(
        request["prompt"],
        format!(
            "Automations stopped {FLOW} at 2026-05-01 00:00 UTC because it reached its limit of 1 run per minute."
        )
    );
    // The rule's numbers as they were when it tripped, kept with the
    // disable.
    assert_eq!(
        rig.card(&key).context().unwrap(),
        DecisionContext::Reenable {
            disabled_at_ms: common::T0,
            disabled_reason: DisabledReason::RunLimitSaturated,
            limit: 1,
            window_ms: 60_000,
            saturated_windows: 1,
        }
    );
    assert_eq!(
        rig.m()
            .rt
            .flow(FLOW)
            .unwrap()
            .unwrap()
            .disabled_by
            .as_deref(),
        Some("runtime")
    );
    rig.pass();
    assert_eq!(rig.fake.all_decision_cards().len(), 1);

    for (choice, enabled, action) in [
        (Some("keep"), false, "decision.declined"),
        (None, false, "decision.expired"),
        (Some("reenable"), true, "flow.reenable"),
    ] {
        let rig = auto_disabled("decision-reenable-option");
        let answer = rig.fake.answer_decision(&key, choice);
        rig.poll();
        rig.pass();
        assert_eq!(
            rig.m().rt.flow(FLOW).unwrap().unwrap().enabled,
            enabled,
            "{choice:?}"
        );
        let elicitation = answer["elicitation_id"].as_str().unwrap();
        assert_eq!(
            rig.audit(elicitation),
            vec![(action.to_owned(), None, None)],
            "{choice:?}"
        );
        assert_eq!(rig.fake.all_decision_cards().len(), 1, "{choice:?}");
        if enabled {
            // The answer settled the card, so there is nothing to withdraw.
            assert_eq!(rig.card(&key).state, CardState::Applied);
            assert!(rig.m().rt.decision_withdrawals_on().unwrap().is_empty());
            // A second auto-disable is a new episode with its own card.
            assert!(rig.admit("third").is_none());
            rig.pass();
            assert_eq!(
                rig.fake
                    .decision_cards(&decisions::reenable_key(FLOW, 2))
                    .len(),
                1
            );
            assert_eq!(rig.fake.all_decision_cards().len(), 2);
        }
    }

    // The operator re-enabled the flow directly, which closed the card. An
    // answer given before the withdrawal reaches the person changes nothing.
    let rig = auto_disabled("decision-reenable-stale");
    rig.m()
        .handle(&Caller::Operator, "flow.enable", json!({"flow_id":FLOW}))
        .unwrap();
    assert_eq!(rig.card(&key).state, CardState::Stale);
    rig.m()
        .handle(&Caller::Operator, "flow.disable", json!({"flow_id":FLOW}))
        .unwrap();
    let answer = rig.fake.answer_decision(&key, Some("reenable"));
    rig.poll();
    assert!(
        !rig.m().rt.flow(FLOW).unwrap().unwrap().enabled,
        "the operator's own disable stands"
    );
    assert_eq!(rig.card(&key).state, CardState::Stale);
    let elicitation = answer["elicitation_id"].as_str().unwrap();
    assert_eq!(rig.audit(elicitation), vec![], "no choice was applied");
}

/// The card's question is closed here and withdrawn from the person's list.
fn assert_withdrawn(rig: &Rig, key: &str) {
    assert_eq!(rig.card(key).state, CardState::Stale);
    assert_eq!(rig.m().rt.decision_withdrawals_on().unwrap().len(), 1);
    rig.pass();
    assert!(rig.m().rt.decision_withdrawals_on().unwrap().is_empty());
    assert_eq!(
        rig.fake.calls_to(wire::CONSENT, "consent.withdraw").len(),
        1
    );
    assert!(rig.fake.decisions.lock().unwrap().open.is_empty());
}

#[test]
fn a_resume_withdraws_the_reenable_card_and_the_next_automatic_stop_raises_a_new_one() {
    let rig = auto_disabled("decision-reenable-resumed");
    rig.m()
        .handle(&Caller::OperatorApp, "flow.enable", json!({"flow_id":FLOW}))
        .unwrap();
    assert_withdrawn(&rig, &decisions::reenable_key(FLOW, 1));

    assert!(rig.admit("third").is_none());
    assert!(!rig.m().rt.flow(FLOW).unwrap().unwrap().enabled);
    rig.pass();
    let next = decisions::reenable_key(FLOW, 2);
    assert_eq!(rig.card(&next).state, CardState::Open);
    assert_eq!(rig.fake.decision_cards(&next).len(), 1);
    assert_eq!(rig.fake.decisions.lock().unwrap().open.len(), 1);
}

#[test]
fn an_uninstall_withdraws_the_reenable_card() {
    let rig = auto_disabled("decision-reenable-uninstalled");
    rig.m()
        .handle(
            &Caller::OperatorApp,
            "flow.uninstall",
            json!({"flow_id":FLOW}),
        )
        .unwrap();
    assert_withdrawn(&rig, &decisions::reenable_key(FLOW, 1));
}

#[test]
fn only_a_pause_that_takes_over_the_automatic_stop_withdraws_the_reenable_card() {
    let rig = auto_disabled("decision-reenable-paused");
    let key = decisions::reenable_key(FLOW, 1);
    rig.m()
        .rt
        .store()
        .write(|tx| {
            tx.execute("UPDATE installs SET author='SYNAPSE'", [])?;
            tx.execute("UPDATE flows SET owner='SYNAPSE'", [])?;
            Ok(())
        })
        .unwrap();
    // The owner can't take the automatic stop over, so it still needs the
    // person's decision.
    let pause = |caller: &Caller| {
        rig.m()
            .handle(caller, "flow.disable", json!({"flow_id":FLOW}))
            .unwrap()["changed"]
            .clone()
    };
    assert_eq!(pause(&common::agent("SYNAPSE")), false);
    assert_eq!(rig.card(&key).state, CardState::Open);
    assert!(rig.m().rt.decision_withdrawals_on().unwrap().is_empty());

    assert_eq!(pause(&Caller::OperatorApp), true);
    assert_withdrawn(&rig, &key);
}

#[test]
fn a_reenable_card_accepted_after_the_resume_is_withdrawn() {
    let rig = Rig::new("decision-reenable-late", Some(tight()));
    rig.install("return 1;");
    rig.admit("first").expect("the first run is admitted");
    assert!(rig.admit("second").is_none(), "the second is refused");
    // The card is on its way to the provider when the person resumes.
    let card = rig.m().rt.decisions_due().unwrap().remove(0);
    let path = DecisionPath::Consent(wire::CONSENT.into());
    rig.m()
        .rt
        .select_decision_path(card.seq, &path, false)
        .unwrap();
    rig.m()
        .handle(&Caller::OperatorApp, "flow.enable", json!({"flow_id":FLOW}))
        .unwrap();
    assert_eq!(rig.card(&card.dedup_key).state, CardState::Stale);
    assert!(rig.m().rt.decision_withdrawals_on().unwrap().is_empty());
    rig.m()
        .rt
        .decision_raised(card.seq, card.revision, "late-card")
        .unwrap();
    assert_eq!(
        rig.m().rt.decision_withdrawals_on().unwrap(),
        [(path, "late-card".to_owned())]
    );
}

/// The reconcile context of core's v2 reconcile vector.
fn reconcile_context(run_id: &str, call_key: &str) -> DecisionContext {
    DecisionContext::Reconcile {
        run_id: run_id.into(),
        run_admitted_at_ms: 1_780_408_800_000,
        step: Some("writer/send".into()),
        call_key: call_key.into(),
        // The pinned request describes a call recorded before the rename.
        op: "prefrontal-core.sink.digest".into(),
        attempts: 2,
        unknown_reason: UnknownReason::ConnectionLost,
    }
}

/// The re-enable context of core's v2 re-enable vector.
fn reenable_context() -> DecisionContext {
    DecisionContext::Reenable {
        disabled_at_ms: 1_780_409_100_000,
        disabled_reason: DisabledReason::RunLimitSaturated,
        limit: 10,
        window_ms: 60_000,
        saturated_windows: 3,
    }
}

fn grant_lost_context() -> DecisionContext {
    DecisionContext::GrantLost {
        provider: "github".into(),
        grant: "opaque:owner/cortexkit/basal:create_issue".into(),
        grant_label: "github: create_issue on cortexkit/basal (owner grant for BASAL)".into(),
        refused_at_ms: 1_780_409_100_000,
    }
}

fn options(list: &[(&str, &str, bool)]) -> Vec<DecisionOption> {
    list.iter()
        .map(|(id, label, decline)| DecisionOption {
            id: (*id).into(),
            label: (*label).into(),
            decline: *decline,
        })
        .collect()
}

/// A card with the inputs of core's test vectors: no dedup key or digest,
/// and core's test title, prompt, option ids and labels, and expiry.
fn vector_card(context: DecisionContext) -> DecisionCard {
    let (list, prompt): (&[(&str, &str, bool)], &str) = match context.kind() {
        DecisionKind::GrantLost => (
            &[
                ("check_now", "Check now", false),
                ("keep_disabled", "Keep disabled", true),
            ],
            "flow-x was disabled after github refused its grant at 2026-06-02 14:05 UTC. Check now re-checks the existing grant; keep disabled stops polling. No answer keeps background polling without applying a choice.",
        ),
        DecisionKind::Reconcile => (
            &[
                ("send_again", "Send again", false),
                ("continue", "Continue: it ran", false),
                ("cancel", "Cancel the run", false),
                ("unresolved", "Leave it unresolved", true),
            ],
            "Run 14:00 of flow-x may not have finished: it reached writer/send and lost \
             track of whether the send went out.",
        ),
        DecisionKind::Reenable => (
            &[
                ("reenable", "Re-enable", false),
                ("disabled", "Keep disabled", true),
            ],
            "flow-x was turned off because it kept hitting its run limit.",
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
        options: options(list),
        expires_in_ms: 60_000,
        require_presence: false,
        time_zone: jiff::tz::TimeZone::UTC,
    }
}

const VECTORS: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/vectors/flow-decision-card-v2"
);

/// The prefrontal service publishes v2 consent-request examples that
/// define the request envelope and typed decision body it accepts. Basal adds
/// phone `facts` as separate display rows; this test removes only that array
/// when comparing core-defined fields, then checks the full request with the
/// fake decoder.
#[test]
fn the_request_builder_preserves_core_vector_fields_and_adds_facts() {
    use sha2::{Digest, Sha256};
    for (file, sha256, card) in [
        (
            "reconcile-request.json",
            "d03a4ee9e1154ec382acbb55470adff30b0517a9b1208725d4ac8ebd83b897c6",
            vector_card(reconcile_context("run-x", "call-x")),
        ),
        (
            "reenable-request.json",
            "b98a31398e173a86b90e85d4a97b9c7bab10490c71cfb87f2f7285fa9a2fa0b7",
            vector_card(reenable_context()),
        ),
        (
            "grant_lost-request.json",
            "5d06530c266b5fa2a9d6a067e8dc3cd42ffb356dd14054ba9a28413b3da9a8fc",
            vector_card(grant_lost_context()),
        ),
    ] {
        let bytes = std::fs::read(format!("{VECTORS}/{file}")).unwrap();
        assert_eq!(
            hex(&Sha256::digest(&bytes)),
            sha256,
            "{file} is the pinned vector"
        );
        let built = decision_request(&card).unwrap();
        assert!(built["facts"].is_array());
        let mut core_shape = built.clone();
        core_shape.as_object_mut().unwrap().remove("facts");
        let text = serde_json::to_string_pretty(&core_shape).unwrap() + "\n";
        assert_eq!(text, String::from_utf8(bytes).unwrap(), "{file}");
        // The fake checks the closed v2 envelope/body, declining default,
        // option effects, and that fact labels and values are strings.
        let fake = Fake::new();
        assert!(
            fake.management(wire::CONSENT, "consent.request", built)
                .is_ok(),
            "{file}"
        );
    }
}

#[test]
fn the_phone_fixture_vectors_are_generated_by_the_engine_card_builders() {
    check_phone_fixture_vectors("flow-decision-phone-v1", &[]);
}

#[test]
fn the_phone_fixture_vectors_with_presence_use_the_same_engine_card_builders() {
    check_phone_fixture_vectors("flow-decision-phone-v1.1", &["card-presence/v1"]);
}

#[test]
fn the_phone_fixture_vectors_with_no_answer_use_the_same_engine_card_builders() {
    check_phone_fixture_vectors(
        "flow-decision-phone-v1.2",
        &["card-presence/v1", "card-no-answer/v1"],
    );
}

#[test]
fn the_phone_fixture_vectors_with_plain_language_use_the_same_engine_card_builders() {
    check_phone_fixture_vectors(
        "flow-decision-phone-v1.3",
        &["card-presence/v1", "card-no-answer/v1"],
    );
}

#[test]
fn the_phone_fixture_vectors_with_a_reconcile_no_answer_use_the_same_engine_card_builders() {
    check_phone_fixture_vectors(
        "flow-decision-phone-v1.4",
        &["card-presence/v1", "card-no-answer/v1"],
    );
}

#[test]
fn the_phone_fixture_vectors_with_local_times_use_the_same_engine_card_builders() {
    check_phone_fixture_vectors(LOCAL_TIMES, &["card-presence/v1", "card-no-answer/v1"]);
}

/// The corpus with the texts of today, except in the re-enable request, whose
/// text of today is in `REENABLE_WORDS`. Times in it are Madrid's.
const LOCAL_TIMES: &str = "flow-decision-phone-v1.5";
/// The re-enable request since its option says "automation".
const REENABLE_WORDS: &str = "flow-decision-phone-v1.7-pretag";
const REENABLE_FILE: &str = "decision-reenable-request.json";

fn check_phone_fixture_vectors(directory: &str, card_capabilities: &[&str]) {
    let pin_historical_text = directory != LOCAL_TIMES;
    let (zone, shown_time) = if pin_historical_text {
        (jiff::tz::TimeZone::UTC, "2026-05-01 00:00 UTC")
    } else {
        (
            jiff::tz::TimeZone::get("Europe/Madrid").unwrap(),
            "2026-05-01 02:00 CEST",
        )
    };
    use basal_host::flow_refusal::{FlowRefusal, RefusalReason};
    use sha2::{Digest, Sha256};

    const STORE_ID: &str = "0123456789abcdef";
    const SAMPLE_RUN: &str = "run-0123456789abcdef-1-0000000000000001";
    const ONE_TIME_RUN: &str = "run-0123456789abcdef-1-0000000000000002";
    const GRANT: &str = "grant:github:read:cortexkit/basal";
    const GRANT_LABEL: &str = "Read GitHub for cortexkit/basal";
    let directory = format!(
        "{}/../../test-vectors/{directory}",
        env!("CARGO_MANIFEST_DIR")
    );

    let reconcile = Rig::with_store_id("phone-decision-reconcile", None, Some(STORE_ID));
    let run = reconcile.lost_post(POST);
    let entropy = run
        .strip_prefix(&format!("run-{STORE_ID}-1-"))
        .expect("full run ID");
    assert_eq!(entropy.len(), 16);
    assert!(entropy.bytes().all(|b| b.is_ascii_hexdigit()));
    let reconcile_record = reconcile.card(&decisions::reconcile_key(FLOW, &run, 0));
    assert_eq!(reconcile_record.kind, DecisionKind::Reconcile);
    assert_eq!(reconcile_record.version, 1);
    let DecisionContext::Reconcile {
        run_id: card_run,
        run_admitted_at_ms,
        call_key,
        op,
        attempts,
        unknown_reason,
        ..
    } = reconcile_record.context().unwrap()
    else {
        panic!("expected reconcile context");
    };
    assert_eq!(card_run, run);
    assert_eq!(call_key, basal_core::ids::idempotency_key(FLOW, &run, 0));
    assert_eq!(run_admitted_at_ms, common::T0);
    assert_eq!(op, "mock.post");
    assert_eq!(attempts, 1);
    assert_eq!(unknown_reason, UnknownReason::ConnectionLost);

    let reenable = dispatch_disabled("phone-decision-reenable", STORE_ID);
    let reenable_record = reenable.card(&decisions::reenable_key(FLOW, 1));
    assert_eq!(reenable_record.kind, DecisionKind::Reenable);
    assert_eq!(reenable_record.version, 1);
    assert_eq!(
        reenable_record.context().unwrap(),
        DecisionContext::Reenable {
            disabled_at_ms: common::T0,
            disabled_reason: DisabledReason::DispatchLimitSaturated,
            limit: 1,
            window_ms: 60_000,
            saturated_windows: 1,
        }
    );

    let grant_lost = Rig::with_store_id("phone-decision-grant-lost", None, Some(STORE_ID));
    grant_lost.fake.catalog.lock().unwrap()["modules"]
        .as_array_mut()
        .unwrap()
        .push(json!({"module_id":"plexus","display_name":"Service Connections","capabilities":{"provides":["flow-scopes/v1"]},"roles":[{"role":"management_surface","operations":[{"name":"read","kind":"query"}],"config_schema":{},"observability":[],"identity_scope":[],"concurrency":"serial"}],"control_ops":[]}));
    let mut grant_manifest = manifest();
    grant_manifest["ops"]
        .as_array_mut()
        .unwrap()
        .push(json!({"module":"plexus","op":"read"}));
    grant_lost.install_with_manifest(
        "return await ops.call('plexus','read',{n:1});",
        grant_manifest,
    );
    let mut refusal = FlowRefusal::new(RefusalReason::ModuleGrantAbsent, "plexus", "read");
    refusal.detail = Some(json!({"grant":GRANT,"grant_label":GRANT_LABEL}));
    grant_lost
        .fake
        .enqueue("read", vec![Err(WireError::Typed(refusal))]);
    let grant_lost_run = grant_lost.admit("grant-loss").expect("run admitted");
    grant_lost.pass();
    let grant_record = grant_lost
        .m()
        .rt
        .decision_cards()
        .unwrap()
        .into_iter()
        .find(|record| record.kind == DecisionKind::GrantLost)
        .unwrap_or_else(|| {
            panic!(
                "grant loss was not recorded for run {grant_lost_run}; state: {:?}",
                grant_lost.m().rt.run(&grant_lost_run).unwrap().state
            )
        });
    assert_eq!(grant_record.kind, DecisionKind::GrantLost);
    assert_eq!(grant_record.version, 1);
    assert_eq!(
        grant_record.context().unwrap(),
        DecisionContext::GrantLost {
            provider: "plexus".into(),
            grant: GRANT.into(),
            grant_label: GRANT_LABEL.into(),
            refused_at_ms: common::T0,
        }
    );

    let fake = Fake::new().with_consent_provider();
    // The renderer reads the same daemon display names as production. Copy the
    // grant provider's declaration into the independent consent fixture too.
    let plexus = grant_lost.fake.catalog.lock().unwrap()["modules"]
        .as_array()
        .unwrap()
        .iter()
        .find(|module| module["module_id"] == "plexus")
        .unwrap()
        .clone();
    fake.catalog.lock().unwrap()["modules"]
        .as_array_mut()
        .unwrap()
        .push(plexus);
    let mut capabilities = vec!["consent/v1"];
    capabilities.extend_from_slice(card_capabilities);
    let mut catalog = fake.catalog.lock().unwrap();
    let cingulate = catalog["modules"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|module| module["module_id"] == wire::CONSENT)
        .unwrap();
    cingulate["capabilities"]["provides"] = json!(capabilities);
    *fake.cached_catalog.lock().unwrap() =
        Some(CatalogSnapshot::from_value(catalog.clone()).unwrap());
    drop(catalog);
    let naming_catalog = SubcCatalog::new(fake.clone()).request_snapshot();
    let consent = CingulateConsent::new(fake.clone());
    let path = consent.decision_path().expect("Cingulate decision path");
    let presence = card_capabilities.contains(&"card-presence/v1");
    let no_answer = card_capabilities.contains(&"card-no-answer/v1");
    let mut records = vec![
        ("decision-reconcile-request.json", reconcile_record.clone()),
        (REENABLE_FILE, reenable_record),
        ("decision-grant-lost-request.json", grant_record),
    ];
    const ONCE_FILE: &str = "decision-reconcile-once-request.json";
    if !pin_historical_text {
        records.insert(1, (ONCE_FILE, reconcile_record));
    }
    let mut files = Vec::new();
    for (file, mut record) in records {
        let once = file == ONCE_FILE;
        if record.kind == DecisionKind::Reconcile {
            let sample_run = if once { ONE_TIME_RUN } else { SAMPLE_RUN };
            let key = basal_core::ids::idempotency_key(FLOW, sample_run, 0);
            record.run_id = Some(sample_run.into());
            record.call_key = Some(key.clone());
            record.dedup_key = decisions::reconcile_key(FLOW, sample_run, 0);
            let mut context: Value = serde_json::from_str(&record.card).unwrap();
            context["run_id"] = json!(sample_run);
            context["call_key"] = json!(key);
            record.card = context.to_string();
        }
        record.require_presence = consent.supports_card_presence(wire::CONSENT);
        let mut card = record
            .to_card(&record.flow_id.clone(), once, &zone, |module| {
                naming_catalog
                    .as_ref()
                    .and_then(|catalog| catalog.module_display_name(module))
            })
            .expect("production decision card");
        if pin_historical_text {
            // Display text evolves without rewriting published corpora. Every
            // other field still comes from the current production builders.
            let historical: Value = serde_json::from_slice(
                &std::fs::read(format!("{directory}/{file}")).expect("historical phone request"),
            )
            .expect("historical phone JSON");
            card.prompt = historical["prompt"].as_str().unwrap().to_owned();
            card.no_answer = historical
                .get("no_answer")
                .and_then(Value::as_str)
                .map(str::to_owned);
        }
        consent
            .raise_decision_on(&path, &card)
            .unwrap_or_else(|error| panic!("the fake provider refused {file}: {error}"));
        let request = fake.decision_cards(&record.dedup_key)[0].1[0].clone();
        assert_eq!(
            request.get("require_presence").and_then(Value::as_bool),
            presence.then_some(true)
        );
        if !pin_historical_text {
            assert_eq!(
                card.no_answer.as_deref(),
                match record.kind {
                    DecisionKind::GrantLost => Some(
                        "If you don't answer, Automations keeps checking in the background and changes nothing."
                    ),
                    DecisionKind::Reconcile if once =>
                        Some("If nobody decides within a day, this run ends."),
                    DecisionKind::Reconcile => Some(
                        "If nobody decides within a day, this run ends and the automation goes on. Its next run may do the same step again."
                    ),
                    DecisionKind::Reenable => None,
                }
            );
        }
        let expected_no_answer = card
            .no_answer
            .as_deref()
            .filter(|_| no_answer)
            .map(|text| json!(text));
        assert_eq!(request.get("no_answer"), expected_no_answer.as_ref());
        assert_eq!(request["title"], card.title);
        let expected_title = match record.kind {
            DecisionKind::Reconcile => "A run of host-flow may not have finished",
            DecisionKind::Reenable => "host-flow was disabled",
            DecisionKind::GrantLost => "host-flow lost a permission",
        };
        assert_eq!(card.title, expected_title);
        assert!(card.title.chars().count() <= 80);
        assert_eq!(request["prompt"], card.prompt);
        let expected_facts = match record.kind {
            DecisionKind::Reconcile => json!([
                {"label":"Run","value":shown_time},
                {"label":"Call in doubt","value":"mock.post, attempt 1"},
                {"label":"Why unknown","value":"The connection closed before a reply came."}
            ]),
            DecisionKind::Reenable => json!([
                {"label":"Disabled at","value":shown_time},
                {"label":"Why disabled","value":"It hit its limit of 1 call per 60-second window in 1 window in a row."}
            ]),
            DecisionKind::GrantLost => json!([
                {"label":"Provider","value":"plexus"},
                {"label":"Grant","value":"Read GitHub for cortexkit/basal"},
                {"label":"Refused at","value":shown_time}
            ]),
        };
        assert_eq!(request["facts"], expected_facts);
        assert!(request["facts"].as_array().unwrap().len() <= 4);
        for fact in request["facts"].as_array().unwrap() {
            assert!(fact["label"].as_str().unwrap().len() <= 32);
            let value = fact["value"].as_str().unwrap();
            assert!(value.len() <= 200);
            assert!(!fact["label"].as_str().unwrap().ends_with(':'));
            assert!(!matches!(value, "null" | "none"));
        }
        assert_eq!(request["scope"], json!({"flow_id":card.flow_id}));
        assert_eq!(
            request["target"],
            json!({"kind":"flow","label":card.flow_id})
        );
        assert_eq!(
            request["expires_in_ms"],
            basal_host::core_consent::DECISION_EXPIRES_IN_MS
        );
        assert!(request["dedup_key"].is_string());
        assert!(request["default"].is_string());
        assert!(request["options"].is_array());
        assert!(request["flow_decision"].is_object());
        assert!(
            request["facts"].is_array(),
            "basal supplies the phone's text facts"
        );
        assert_eq!(
            request.get("args_digest").is_some(),
            record.kind == DecisionKind::Reconcile
        );

        let text = serde_json::to_string_pretty(&request).expect("pretty JSON") + "\n";
        let bytes = text.into_bytes();
        if file == REENABLE_FILE && !pin_historical_text {
            check_reenable_words(&bytes);
        }
        let committed = std::fs::read(format!("{directory}/{file}")).unwrap_or_else(|_| {
            panic!(
                "missing {file}; generated bytes:\n{}",
                String::from_utf8_lossy(&bytes)
            )
        });
        // Every corpus here still has the earlier label of the re-enable option.
        let expected = if file == REENABLE_FILE {
            let mut request: Value = serde_json::from_slice(&committed).unwrap();
            common::automation_words::say_automation(&mut request);
            (serde_json::to_string_pretty(&request).unwrap() + "\n").into_bytes()
        } else {
            committed.clone()
        };
        assert_eq!(
            expected,
            bytes,
            "{file} differs from the production builder; generated bytes:\n{}",
            String::from_utf8_lossy(&bytes)
        );
        files.push((file, committed));
    }

    let readme = std::fs::read(format!("{directory}/README.md")).expect("phone vector README");
    let mut sums = String::new();
    sums.push_str(&format!("{}  README.md\n", hex(&Sha256::digest(&readme))));
    for (file, bytes) in &files {
        sums.push_str(&format!("{}  {file}\n", hex(&Sha256::digest(bytes))));
    }
    let committed_sums = std::fs::read_to_string(format!("{directory}/SHA256SUMS"))
        .unwrap_or_else(|_| panic!("missing SHA256SUMS; generated contents:\n{sums}"));
    assert_eq!(
        committed_sums, sums,
        "SHA256SUMS differs from generated bytes:\n{sums}"
    );
}

/// Compares the re-enable request, byte for byte, with the corpus that has its
/// words of today, or writes that corpus with `BASAL_WRITE_VECTORS=1`.
fn check_reenable_words(bytes: &[u8]) {
    use sha2::{Digest, Sha256};
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors")
        .join(REENABLE_WORDS);
    let readme = std::fs::read(dir.join("README.md")).expect("phone vector README");
    let sums = format!(
        "{}  README.md\n{}  {REENABLE_FILE}\n",
        hex(&Sha256::digest(&readme)),
        hex(&Sha256::digest(bytes))
    );
    if std::env::var("BASAL_WRITE_VECTORS").as_deref() == Ok("1") {
        std::fs::write(dir.join(REENABLE_FILE), bytes).unwrap();
        std::fs::write(dir.join("SHA256SUMS"), sums).unwrap();
        return;
    }
    assert_eq!(std::fs::read(dir.join(REENABLE_FILE)).unwrap(), bytes);
    assert_eq!(
        std::fs::read_to_string(dir.join("SHA256SUMS")).unwrap(),
        sums
    );
}

#[test]
fn decision_requests_follow_core_rules_and_the_fake_core_refuses_any_other() {
    let mut good = vector_card(reconcile_context("run-1", "key-1"));
    good.dedup_key = Some("flow_decision:test".into());
    good.args_digest = Some("00".repeat(32));
    let sent = decision_request(&good).unwrap();
    assert_eq!(sent["dedup_key"], "flow_decision:test");
    assert_eq!(sent["args_digest"], "00".repeat(32));
    assert!(sent["facts"].is_array(), "basal supplies phone facts");
    // basal refuses to send a card that breaks core's rules.
    let with = |list: &[(&str, &str, bool)]| DecisionCard {
        options: options(list),
        ..good.clone()
    };
    for bad in [
        with(&[("a", "A", true)]),
        with(&[
            ("a", "A", true),
            ("b", "B", false),
            ("c", "C", false),
            ("d", "D", false),
            ("e", "E", false),
        ]),
        with(&[("a", "A", true), ("b", "B", true)]),
        with(&[("a", "A", false), ("b", "B", false)]),
        with(&[("a", "A", true), ("a", "B", false)]),
        with(&[("a", "A", true), ("b", " ", false)]),
        DecisionCard {
            version: 0,
            ..good.clone()
        },
        DecisionCard {
            expires_in_ms: 0,
            ..good.clone()
        },
        DecisionCard {
            expires_in_ms: 86_400_001,
            ..good.clone()
        },
        DecisionCard {
            context: DecisionContext::Reconcile {
                run_id: "run-1".into(),
                run_admitted_at_ms: 0,
                step: None,
                call_key: "key-1".into(),
                op: "Mock.Post".into(),
                attempts: 1,
                unknown_reason: UnknownReason::ConnectionLost,
            },
            ..good.clone()
        },
        DecisionCard {
            context: DecisionContext::Reconcile {
                run_id: "run-1".into(),
                run_admitted_at_ms: 0,
                step: None,
                call_key: "key-1".into(),
                op: "mock.post".into(),
                attempts: 0,
                unknown_reason: UnknownReason::ConnectionLost,
            },
            ..good.clone()
        },
        DecisionCard {
            context: DecisionContext::Reenable {
                disabled_at_ms: 0,
                disabled_reason: DisabledReason::RunLimitSaturated,
                limit: 0,
                window_ms: 60_000,
                saturated_windows: 1,
            },
            ..good.clone()
        },
    ] {
        assert!(decision_request(&bad).is_err(), "{bad:?}");
    }
    // The fake provider takes the good request and refuses every breach of
    // the contract's rules, with core's code.
    let fake = Fake::new();
    let core = |request: Value| fake.management(wire::CONSENT, "consent.request", request);
    assert!(core(sent.clone()).is_ok());
    let invalid = "elicitation_invalid_request";
    let fail_closed = "elicitation_fail_closed_required";
    let breach = |change: &dyn Fn(&mut Value), code: &'static str| {
        let mut v = sent.clone();
        change(&mut v);
        (v, code)
    };
    for (request, code) in [
        breach(&|v| v["options"][0]["effect"] = json!("grant"), invalid),
        breach(&|v| v["options"][3]["effect"] = json!("choose"), invalid),
        breach(&|v| v["options"] = json!([v["options"][3]]), invalid),
        breach(&|v| v["default"] = json!("send_again"), fail_closed),
        breach(&|v| v["on_expiry"] = json!("allow"), fail_closed),
        breach(&|v| v["session_ref"] = json!("ses-1"), invalid),
        breach(&|v| v["session_ref"] = Value::Null, invalid),
        breach(&|v| v["parent_session_ref"] = Value::Null, invalid),
        breach(&|v| v["subject"] = json!({"label":"x"}), invalid),
        breach(&|v| v["flow_install"] = json!({}), invalid),
        // A v1 body, without the typed context, is refused.
        breach(
            &|v| {
                v["flow_decision"] = json!({"flow_id":"flow-x","version":3,
                    "decision":"reconcile","run_id":"run-1","call_key":"key-1"})
            },
            invalid,
        ),
        breach(&|v| v["flow_decision"]["unknown"] = json!(true), invalid),
        breach(
            &|v| v["flow_decision"]["unknown_reason"] = json!("lost"),
            invalid,
        ),
        breach(&|v| v["flow_decision"]["op"] = json!("post"), invalid),
        breach(&|v| v["flow_decision"]["attempts"] = json!(0), invalid),
        breach(
            &|v| {
                v["flow_decision"]["decision"] = json!("reenable");
            },
            invalid,
        ),
        breach(&|v| v["flow_decision"]["version"] = json!(0), invalid),
        breach(
            &|v| {
                v.as_object_mut().unwrap().remove("flow_decision");
            },
            invalid,
        ),
        breach(&|v| v["expires_in_ms"] = json!(86_400_001), invalid),
        breach(
            &|v| {
                let o = v.as_object_mut().unwrap();
                o.remove("scope");
                o.remove("args_digest");
            },
            invalid,
        ),
    ] {
        match core(request.clone()) {
            Err(WireError::Refused { code: got, .. }) => assert_eq!(got, code, "{request}"),
            other => panic!("accepted {request}: {other:?}"),
        }
    }
    // Only basal may raise the card.
    *fake.requester.lock().unwrap() = "reserved:plexus".into();
    assert!(matches!(
        core(sent.clone()),
        Err(WireError::Refused { code, .. }) if code == "elicitation_requester_refused"
    ));
    *fake.requester.lock().unwrap() = wire::BASAL.into();
    // The provider takes flow_decision cards only.
    let mut install = sent.clone();
    install["kind"] = json!("flow_install");
    assert!(matches!(core(install), Err(WireError::Refused { .. })));
    // And a flow_decision card takes no execution report.
    let id = core(sent).unwrap()["elicitation_id"].clone();
    assert!(matches!(
        fake.management(
            wire::CONSENT,
            "consent.report_execution",
            json!({"elicitation_id":id,"execution":"executed"})
        ),
        Err(WireError::Refused { code, .. }) if code == "elicitation_invalid_execution"
    ));
}

#[test]
fn grant_lost_phone_vector_and_production_prompt_are_pinned() {
    use sha2::{Digest, Sha256};
    let bytes = std::fs::read(format!("{VECTORS}/grant_lost-phone.json")).unwrap();
    assert_eq!(
        hex(&Sha256::digest(&bytes)),
        "891c6ffb7200b6eab607204ddeb017bc8c35647e474841ad17f70f2aefb46364"
    );
    let phone: Value = serde_json::from_slice(&bytes).unwrap();
    let request = decision_request(&vector_card(grant_lost_context())).unwrap();
    assert_eq!(phone["flowDecision"], request["flow_decision"]);
    assert!(request["flow_decision"].get("version").is_none());
    assert_eq!(
        basal_core::decisions::prompt(
            "flow-x",
            &grant_lost_context(),
            &jiff::tz::TimeZone::UTC,
            |_| None
        ),
        "flow-x stopped because github refused one of its permissions at 2026-06-02 14:05 UTC. Check now tries the permission again. Keep disabled stops checking."
    );
    assert_eq!(phone["facts"][4]["value"], "2026-06-02 14:05 UTC");
}

#[test]
fn repeated_grant_loss_raises_one_card_and_enable_retracts_it_after_restart() {
    use basal_host::flow_refusal::{FlowRefusal, RefusalReason};
    let mut rig = Rig::new("grant-card-restart", None);
    rig.install(
        "return await Promise.all([ops.call('mock','post',{n:1}),ops.call('mock','post',{n:2})]);",
    );
    // Both calls are committed before either refusal can disable the flow.
    // The rendezvous makes the repeat independent of thread scheduling.
    *rig.fake.post_barrier.lock().unwrap() = Some(Arc::new(std::sync::Barrier::new(2)));
    let mut refusal = FlowRefusal::new(RefusalReason::ModuleGrantAbsent, "mock", "post");
    refusal.detail = Some(json!({"grant":"opaque-grant","grant_label":"mock: post"}));
    rig.fake.enqueue(
        "post",
        vec![
            Err(WireError::Typed(refusal.clone())),
            Err(WireError::Typed(refusal)),
        ],
    );
    rig.admit("grant-loss").unwrap();
    rig.pass();
    let cards = rig.m().rt.decision_cards().unwrap();
    assert_eq!(cards.len(), 1);
    assert_eq!(cards[0].kind, DecisionKind::GrantLost);
    assert_eq!(cards[0].revision, 2);
    assert_eq!(rig.fake.decision_cards(&cards[0].dedup_key).len(), 1);
    let requests = rig.fake.decision_cards(&cards[0].dedup_key)[0].1.clone();
    assert_eq!(
        requests.last().unwrap()["flow_decision"]["grant"],
        "opaque-grant"
    );
    assert!(
        requests.last().unwrap()["flow_decision"]
            .get("version")
            .is_none()
    );
    assert!(rig.fake.calls("grants.offer").is_empty());
    *rig.fake.post_barrier.lock().unwrap() = None;
    rig.m().rt.enable_flow(FLOW).unwrap();
    assert_eq!(rig.m().rt.decision_withdrawals_on().unwrap().len(), 1);
    rig.crash();
    rig.start(Arc::new(NoHooks));
    rig.pass();
    assert!(rig.m().rt.decision_withdrawals_on().unwrap().is_empty());
    assert_eq!(
        rig.fake.calls_to(wire::CONSENT, "consent.withdraw").len(),
        1
    );
    assert!(rig.fake.decisions.lock().unwrap().open.is_empty());
}
