use super::*;
use crate::test_support::logs::CapturedLogs;
use crate::{Clock, Config, Durability, InstallGate, InstallRequest, Store};
use basal_host::{
    CallClass, CallRequest, Catalog, CompletionSink, Dispatched, Host, HostOutcome, MockCatalog,
    OpDecl, OpKind, TransportError,
};
use basal_proto::{CallKind, Settlement};
use serde_json::json;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
};

static NEXT: AtomicUsize = AtomicUsize::new(0);
const BODY: &str = "{\"changed\": true}";

#[path = "events_tests/combined.rs"]
mod combined;

struct Source {
    replies: Mutex<Vec<std::result::Result<Dispatched, TransportError>>>,
    calls: Mutex<Vec<CallRequest>>,
    on_call: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    readiness_refusal: Mutex<Option<basal_host::flow_refusal::FlowRefusal>>,
    /// Whether core reads the messages of `owner_cards`.
    reads_owner_cards: AtomicBool,
    /// What the vault answers about the keys of an install. Without it, no vault
    /// tracks them.
    key_status: Mutex<Option<serde_json::Value>>,
}
impl Host for Source {
    fn supports_core_capability(&self, capability: &str) -> bool {
        capability == "flow-owner-cards/v1" && self.reads_owner_cards.load(Ordering::Relaxed)
    }
    fn core_capability_at_hand(&self, capability: &str) -> bool {
        self.supports_core_capability(capability)
    }
    fn supports_flow_install_status(
        &self,
    ) -> std::result::Result<bool, basal_host::transport::WireError> {
        Ok(self.key_status.lock().unwrap().is_some())
    }
    fn flow_install_key_status(
        &self,
        _: &basal_host::flow_install_keys::Identity,
    ) -> std::result::Result<basal_host::flow_install_keys::Status, basal_host::transport::WireError>
    {
        let status = self.key_status.lock().unwrap().clone().unwrap();
        Ok(serde_json::from_value(status).unwrap())
    }
    fn classify(&self, _: &CallKind) -> CallClass {
        CallClass::Query
    }
    fn dispatch(&self, request: &CallRequest) -> std::result::Result<Dispatched, TransportError> {
        self.calls.lock().unwrap().push(request.clone());
        if let Some(on_call) = self.on_call.lock().unwrap().take() {
            on_call();
        }
        self.replies.lock().unwrap().remove(0)
    }
    fn provider_ready(
        &self,
        _: &str,
        _: &CallKind,
    ) -> std::result::Result<(), basal_host::flow_refusal::FlowRefusal> {
        match self.readiness_refusal.lock().unwrap().clone() {
            Some(refusal) => Err(refusal),
            None => Ok(()),
        }
    }
    fn now_ms(&self) -> f64 {
        0.0
    }
    fn random(&self) -> f64 {
        0.5
    }
    fn attach(&self, _: Arc<dyn CompletionSink>) {}
}
struct Fixture {
    rt: Runtime,
    source: Arc<Source>,
    catalog: MockCatalog,
    path: std::path::PathBuf,
}
impl Fixture {
    fn new(max_runs: u32) -> Self {
        let path = std::env::temp_dir().join(format!(
            "basal-events-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let store = Arc::new(Store::open(path.join("basal.db"), Durability::throwaway()).unwrap());
        let source = Arc::new(Source {
            replies: Mutex::new(Vec::new()),
            calls: Mutex::new(Vec::new()),
            on_call: Mutex::new(None),
            readiness_refusal: Mutex::new(None),
            reads_owner_cards: AtomicBool::new(false),
            key_status: Mutex::new(None),
        });
        let catalog = MockCatalog::new();
        catalog.set_event(
            "plexus",
            "github_pr_changed",
            1,
            basal_host::EventDecl {
                headers: vec!["repo".into(), "branch".into()],
                origin: basal_host::EventOrigin::External,
                body: basal_host::EventBody::Resolved {
                    resolve_op: basal_host::catalog::EVENT_BODY_OP.into(),
                },
            },
        );
        catalog.set_op(
            "plexus",
            basal_host::catalog::EVENT_BODY_OP,
            OpDecl {
                kind: Some(OpKind::Query),
                cause_echo: false,
                shell_capable: false,
            },
        );
        let rt = Runtime::new(
            store,
            source.clone(),
            Arc::new(catalog.clone()),
            Arc::new(crate::NoHooks),
            None,
            Config {
                clock: Clock::manual(1_000),
                install_gate: InstallGate::Off,
                rate: crate::RateLimits {
                    max_runs,
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .expect("runtime startup");
        Self {
            rt,
            source,
            catalog,
            path,
        }
    }
    fn request(&self, id: &str) -> InstallRequest {
        InstallRequest { script: "return trigger.event.body;".into(), author: "local:unverified".into(), loop_override: false, manifest: json!({"id":id,"version":1,"explanation":"Exercises the declared trigger and grants for a test, without additional effects.","purpose":"Receive a module event", "trigger":{"events":[{"module":"plexus","name":"github_pr_changed","version":1}]}, "ops":[{"module":"plexus","op":basal_host::catalog::EVENT_BODY_OP}]}).to_string() }
    }
    fn approve(&self, id: &str) {
        self.approve_version(id, 1);
    }
    fn approve_max_age(&self, id: &str, max_age: &str) {
        let mut request = self.request(id);
        let mut manifest: serde_json::Value = serde_json::from_str(&request.manifest).unwrap();
        manifest["trigger"]["events"][0]["max_age"] = json!(max_age);
        request.manifest = manifest.to_string();
        let installed = self.rt.install(&request).unwrap();
        self.rt
            .approve(id, 1, &installed.code_hash, "test-approved")
            .unwrap();
    }
    fn approve_version(&self, id: &str, version: u32) {
        self.catalog.set_event(
            "plexus",
            "github_pr_changed",
            version,
            self.catalog
                .event("plexus", "github_pr_changed", 1)
                .unwrap(),
        );
        let mut request = self.request(id);
        let mut manifest: serde_json::Value = serde_json::from_str(&request.manifest).unwrap();
        manifest["trigger"]["events"][0]["version"] = json!(version);
        request.manifest = manifest.to_string();
        let installed = self.rt.install(&request).unwrap();
        self.rt
            .approve(id, 1, &installed.code_hash, "test-approved")
            .unwrap();
    }
    fn run(&self) -> crate::Run {
        self.run_version(1)
    }
    fn run_version(&self, version: u32) -> crate::Run {
        self.approve_version("flow", version);
        let mut notice = notice(0);
        notice.subject = format!("ck.account.event.plexus.github_pr_changed.v{version}");
        self.rt.admit_events(&[notice]).unwrap();
        let id: String = self
            .rt
            .store()
            .read(|c| Ok(c.query_row("SELECT run_id FROM live_runs", [], |r| r.get(0))?))
            .unwrap();
        self.rt.run(&id).unwrap()
    }
    fn reply(&self, value: serde_json::Value, settlement: Settlement) {
        self.source
            .replies
            .lock()
            .unwrap()
            .push(Ok(Dispatched::Completed(HostOutcome {
                settlement,
                value: JsonText::new(value.to_string()).unwrap(),
                usage: None,
            })));
    }
}

#[path = "owner_notice_tests.rs"]
mod owner_notices;

#[path = "owner_cards_tests.rs"]
mod owner_cards;

#[test]
fn reader_token_subjects_parse_via_naming_and_never_trigger_flows() {
    let f = Fixture::new(60);
    f.approve("flow");
    for reader in ["basal", "other", "v2"] {
        let mut notice = notice(0);
        notice.subject.push('.');
        notice.subject.push_str(reader);
        assert_eq!(
            parse_subject(&notice.subject).unwrap().reader.as_deref(),
            Some(reader)
        );
        assert_eq!(
            notice.identity().unwrap(),
            ("plexus", "github_pr_changed", 1)
        );
        assert_eq!(f.rt.admit_events(&[notice]).unwrap().matched, 0);
    }
    assert_eq!(f.rt.admit_events(&[notice(1)]).unwrap().admitted, 1);
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}
fn notice(n: u64) -> Notice {
    use sha2::{Digest, Sha256};
    Notice {
        published_at_ms: 1_000,
        subject: "ck.account.event.plexus.github_pr_changed.v1".into(),
        event_key: format!("{n:064x}"),
        digest: format!("{:x}", Sha256::digest(BODY.as_bytes())),
        headers: BTreeMap::from([("repo".into(), "owner/repo".into())]),
    }
}

#[test]
fn event_subscription_diagnostics_refresh_after_sixty_seconds() {
    let f = Fixture::new(60);
    let now = Instant::now();
    let lookup = |now| {
        f.rt.has_enabled_event_subscription_at("plexus", "github_pr_changed", now)
            .unwrap()
    };
    let reads = || f.rt.store().burst_reads_for_test().0;
    let before = reads();
    assert!(!lookup(now));
    assert_eq!(reads(), before + 1);

    f.approve("flow");
    let approved = reads();
    assert!(!lookup(now + std::time::Duration::from_secs(59)));
    assert_eq!(reads(), approved);
    assert!(lookup(now + std::time::Duration::from_secs(60)));
    assert_eq!(reads(), approved + 1);
    assert!(lookup(now + std::time::Duration::from_secs(61)));
    assert_eq!(reads(), approved + 1);
}

#[test]
fn event_admission_reuses_parsed_approved_manifest() {
    let f = Fixture::new(60);
    f.approve("flow");
    let parses = || f.rt.store().event_manifests.parses.load(Ordering::Relaxed);
    assert_eq!(parses(), 0);
    assert_eq!(f.rt.admit_events(&[notice(1)]).unwrap().admitted, 1);
    assert_eq!(parses(), 1);
    assert_eq!(f.rt.admit_events(&[notice(1)]).unwrap().duplicate, 1);
    assert_eq!(parses(), 1);
}

/// Ended reminders and watches keep their row with state 'enabled'. Hundreds
/// of them pile up, so an event must not cost a lookup for each.
#[test]
fn events_do_not_look_up_removed_flows() {
    let f = Fixture::new(60);
    f.approve("gone");
    f.rt.store()
        .write(|tx| {
            tx.execute("UPDATE flows SET removed=1 WHERE flow_id='gone'", [])?;
            Ok(())
        })
        .unwrap();
    let parses = || f.rt.store().event_manifests.parses.load(Ordering::Relaxed);
    assert_eq!(f.rt.admit_events(&[notice(1)]).unwrap().matched, 0);
    assert!(
        !f.rt
            .has_enabled_event_subscription("plexus", "github_pr_changed")
            .unwrap()
    );
    assert_eq!(parses(), 0);
    f.approve("here");
    assert_eq!(f.rt.admit_events(&[notice(2)]).unwrap().admitted, 1);
    assert_eq!(parses(), 1);
}

#[test]
fn notices_nobody_waits_for_look_up_no_flow() {
    let f = Fixture::new(1_000);
    for n in 0..20 {
        f.approve(&format!("flow-{n:02}"));
    }
    let rang = Arc::new(AtomicU64::new(0));
    f.rt.on_work(Arc::new({
        let rang = rang.clone();
        move || {
            rang.fetch_add(1, Ordering::SeqCst);
        }
    }));
    let counts = || f.rt.store().event_subscriptions.reads_and_offers();
    let reads = || f.rt.store().burst_reads_for_test().0;
    let unwanted = |n: u64| {
        let mut notice = notice(n);
        notice.subject = "ck.account.event.subc.activity.v1".into();
        notice
    };
    let before = reads();
    for n in 0..100 {
        assert_eq!(
            f.rt.admit_events(&[unwanted(n)]).unwrap(),
            Report::default()
        );
    }
    assert_eq!(
        counts(),
        (1, 0),
        "one read of the approvals for all of them"
    );
    assert_eq!(reads(), before + 100, "each batch looks for admitted runs");
    assert_eq!(
        rang.load(Ordering::SeqCst),
        0,
        "the engine has nothing to do"
    );

    // A version nobody declared, and a notice for one reader.
    let mut newer = notice(1);
    newer.subject = "ck.account.event.plexus.github_pr_changed.v2".into();
    let mut addressed = notice(2);
    addressed.subject.push_str(".basal");
    f.rt.admit_events(&[newer, addressed]).unwrap();
    assert_eq!(counts(), (1, 0));

    let report = f.rt.admit_events(&[unwanted(1), notice(1)]).unwrap();
    assert_eq!((report.matched, report.admitted), (20, 20));
    assert_eq!(counts(), (1, 20));
}

/// An offered event reads the flow's approval, with its script, only once, even
/// when it starts a run. Admission does not parse again a manifest whose
/// deadline and state epoch it has kept.
#[test]
fn an_admitted_event_reads_its_approval_once() {
    let reads = || install::APPROVAL_READS.with(|reads| reads.replace(0));
    let parses = || crate::admission::MANIFEST_PARSES.with(|parses| parses.replace(0));
    let f = Fixture::new(3);
    let flows = 4;
    for n in 0..flows {
        f.approve(&format!("flow-{n}"));
    }
    f.rt.admit_events(&[notice(0)]).unwrap();
    reads();
    parses();
    let report = f.rt.admit_events(&[notice(1), notice(2)]).unwrap();
    assert_eq!(report.admitted, 2 * flows);
    assert_eq!(reads(), 2 * flows);
    // Usually none. Other tests share what admission keeps, and can push a
    // manifest out of it between the two batches.
    assert!(parses() <= flows);

    // The same for an event that waited until the flow could take it.
    let report = f.rt.admit_events(&[notice(3)]).unwrap();
    assert_eq!((report.admitted, report.queued), (0, flows));
    f.rt.config.clock.set(1_000 + 60 * 60 * 1_000);
    reads();
    assert_eq!(f.rt.drain_event_backlog().unwrap(), flows);
    assert_eq!(reads(), flows);
}

/// Every way a flow starts or stops waiting for an event is seen by the next
/// notice.
#[test]
fn the_subscriber_index_follows_every_approval_change() {
    let f = Fixture::new(1_000);
    let next = AtomicU64::new(0);
    let matched = || {
        let n = next.fetch_add(1, Ordering::SeqCst);
        f.rt.admit_events(&[notice(n)]).unwrap().matched
    };
    assert_eq!(matched(), 0);
    f.approve("flow");
    assert_eq!(matched(), 1);
    f.rt.disable_flow("flow", &install::Actor::Operator("operator".into()), "test")
        .unwrap();
    assert_eq!(matched(), 0);
    f.rt.enable_flow("flow").unwrap();
    assert_eq!(matched(), 1);

    let store = f.rt.store();
    // A transaction reads its own changes. Once it is rolled back, what it
    // read must be forgotten.
    let rolled_back: crate::Result<()> = store.write(|tx| {
        tx.execute("UPDATE flows SET removed=1 WHERE flow_id='flow'", [])?;
        let seen = store.event_subscriptions.subscribers(store, tx)?;
        assert!(seen.of(&notice(0)).is_empty());
        Err(CoreError::Invalid("rolled back".into()))
    });
    assert!(rolled_back.is_err());
    assert_eq!(matched(), 1);
    for (sql, expected) in [
        ("UPDATE installs SET state='superseded'", 0),
        ("UPDATE installs SET state='approved'", 1),
        ("UPDATE flows SET removed=1", 0),
    ] {
        store
            .write(|tx| {
                tx.execute(sql, [])?;
                Ok(())
            })
            .unwrap();
        assert_eq!(matched(), expected, "{sql}");
    }
}

/// A flow whose parameters can't be read records each event, also those it
/// doesn't declare, because nothing can tell what it waits for.
#[test]
fn an_unreadable_flow_still_records_every_event() {
    let f = Fixture::new(60);
    let mut manifest: serde_json::Value =
        serde_json::from_str(&f.request("watch").manifest).unwrap();
    manifest["params"] = json!({"repo":{"type":"string","max_bytes":4096}});
    manifest["template"] = json!({"max_per_agent":10,"max_lifetime":"1d"});
    manifest["trigger"]["events"][0]["match"] = json!({"repo":"$params.repo"});
    template_without_values(&f, manifest, json!({"repo":"owner/repo"}));
    f.approve("flow");
    let mut unwanted = notice(1);
    unwanted.subject = "ck.account.event.subc.activity.v1".into();
    assert_eq!(
        f.rt.admit_events(&[unwanted, notice(2)]).unwrap().admitted,
        1
    );
    assert_eq!(corrupt_audits(&f), 2);
}

/// Instantiate a registered template for an agent, then delete its stored
/// values so reading its effective manifest fails for that flow alone.
fn template_without_values(f: &Fixture, manifest: serde_json::Value, params: serde_json::Value) {
    let owner = "agent_47120287c700722b";
    f.catalog.add_named_agent(owner, "Owner");
    let id = manifest["id"].as_str().unwrap().to_owned();
    f.rt.register_approved_package_fixture("return 1;", &manifest.to_string())
        .unwrap();
    let flow = f.rt.instantiate(&id, 1, owner, &params, "1h").unwrap()["flow_id"]
        .as_str()
        .unwrap()
        .to_owned();
    f.rt.store()
        .write(|tx| {
            tx.execute(
                "DELETE FROM template_event_outbox WHERE flow_id=?1",
                [&flow],
            )?;
            tx.execute("DELETE FROM template_instances WHERE flow_id=?1", [&flow])?;
            Ok(())
        })
        .unwrap();
    let enabled = f.rt.store().read(|c| {
        Ok(
            c.query_row("SELECT state FROM flows WHERE flow_id=?1", [&flow], |r| {
                r.get::<_, String>(0)
            })?,
        )
    });
    assert_eq!(enabled.unwrap(), "enabled");
}

fn corrupt_audits(f: &Fixture) -> i64 {
    f.rt.store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT COUNT(*) FROM audit WHERE action='event.corrupt'",
                [],
                |r| r.get(0),
            )?)
        })
        .unwrap()
}

#[test]
fn event_admission_skips_schedule_only_flows_before_reading_their_parameters() {
    let f = Fixture::new(60);
    template_without_values(
        &f,
        json!({"id":"timer","version":1,"purpose":"Run on a timer",
            "explanation":"Exercises a parameterised schedule for a test, without additional effects.",
            "trigger":{"schedule":{"cron":"$params.at"}},
            "params":{"at":{"type":"cron","max_per_day":1}},
            "template":{"max_per_agent":1,"max_lifetime":"1d"}}),
        json!({"at":"0 9 * * 1-5"}),
    );
    f.approve("flow");
    let report = f.rt.admit_events(&[notice(1)]).unwrap();
    assert_eq!(report.admitted, 1);
    assert_eq!(corrupt_audits(&f), 0);
}

#[test]
fn event_subscription_lookup_skips_an_unreadable_flow_and_warns_once() {
    let f = Fixture::new(60);
    let mut manifest: serde_json::Value =
        serde_json::from_str(&f.request("watch").manifest).unwrap();
    manifest["params"] = json!({"repo":{"type":"string","max_bytes":4096}});
    manifest["template"] = json!({"max_per_agent":10,"max_lifetime":"1d"});
    manifest["trigger"]["events"][0]["match"] = json!({"repo":"$params.repo"});
    template_without_values(&f, manifest, json!({"repo":"owner/repo"}));
    f.approve("flow");
    let logs = CapturedLogs::default();
    assert!(
        f.rt.has_enabled_event_subscription("plexus", "github_pr_changed")
            .unwrap()
    );
    assert!(
        !f.rt
            .has_enabled_event_subscription("subc", "activity")
            .unwrap()
    );
    assert!(
        !f.rt
            .has_enabled_event_subscription("broca", "route_fact")
            .unwrap()
    );
    let events = logs.0.lock().unwrap();
    let skipped: Vec<_> = events
        .iter()
        .filter(|(_, fields)| fields.contains("event subscriptions cannot be read"))
        .collect();
    assert_eq!(skipped.len(), 1, "{events:?}");
    assert_eq!(skipped[0].0, tracing::Level::WARN);
    assert!(skipped[0].1.contains("flow_id=watch_"), "{skipped:?}");
}
fn reply() -> serde_json::Value {
    json!({"result":{"body":BODY,"digest":notice(0).digest,"event_key":notice(0).event_key,"event_name":"github_pr_changed"}})
}

#[test]
fn hierarchical_subject_identity_borrows_complete_name_and_last_version() {
    for (subject, name, version) in [
        ("ck.account.event.broca.run.started.v1", "run.started", 1),
        (
            "ck.account.event.broca.run.task.step.started.v23",
            "run.task.step.started",
            23,
        ),
    ] {
        let mut notice = notice(0);
        notice.subject = subject.into();
        let identity = notice.subject_identity().unwrap();
        assert_eq!(identity, ("broca", name, version));
        let start = "ck.account.event.broca.".len();
        assert_eq!(identity.1.as_ptr(), notice.subject[start..].as_ptr());
        assert_eq!(notice.identity().unwrap(), identity);
        assert_eq!(notice.target_flow().unwrap(), None);
    }
}

#[test]
fn identity_accepts_module_chosen_keys_and_refuses_unprintable_or_oversized_ones() {
    let mut notice = notice(0);
    for key in [
        "a".repeat(64),
        "ed1234f24de8d5bfb35fafde87f58052:turn_ended:7".into(),
        "k".into(),
        "x".repeat(256),
    ] {
        notice.event_key = key.clone();
        assert!(notice.identity().is_ok(), "{key}");
    }
    for key in [
        String::new(),
        "x".repeat(257),
        "has space".into(),
        "tab\tkey".into(),
        "caf\u{e9}".into(),
    ] {
        notice.event_key = key.clone();
        assert!(notice.identity().is_err(), "{key:?}");
    }
}

#[test]
fn subject_identity_refuses_five_name_tokens() {
    let mut notice = notice(0);
    notice.subject = "ck.account.event.broca.run.task.step.work.started.v1".into();
    assert!(notice.subject_identity().is_err());
}

#[test]
fn subject_identity_refuses_version_shaped_name_tokens() {
    let mut notice = notice(0);
    for name in [
        "v2",
        "v2.started",
        "run.v0",
        "run.v01.started",
        "run.v999999999999999999999",
    ] {
        notice.subject = format!("ck.account.event.broca.{name}.v1");
        assert!(notice.subject_identity().is_err(), "{name}");
    }
    for name in ["v", "v.started", "run.v2_started", "run.v2a"] {
        notice.subject = format!("ck.account.event.broca.{name}.v1");
        assert_eq!(notice.subject_identity().unwrap(), ("broca", name, 1));
    }
}

#[test]
fn hierarchical_subject_identity_refuses_empty_wildcard_and_bad_version_tokens() {
    let mut notice = notice(0);
    for subject in [
        "ck.account.event.broca.run..started.v1",
        "ck.account.event.broca.run.*.v1",
        "ck.account.event.broca.run.>.v1",
        "ck.account.event.broca.run.started.v0",
        "ck.account.event.broca.run.started.v01",
        "ck.account.event.broca.run.started.v+1",
        "ck.account.event.broca.run.started.v4294967296",
        "ck.account.event.broca.run.started.1",
    ] {
        notice.subject = subject.into();
        assert!(notice.subject_identity().is_err(), "{subject}");
    }
}

#[test]
fn header_patterns_match_only_present_nonempty_values() {
    for (key, pattern, value, expected) in [
        ("repo", "cortexkit/*", "CortexKit/basal", true),
        ("repo", "CORTEXKIT/*", "cortexkit/basal", true),
        ("repo", "cortexkit/*", "other/basal", false),
        ("repo", "*", "", false),
        ("branch", "main", "Main", false),
        ("branch", "main", "main", true),
        ("branch", "feature/*", "feature/a/b", true),
        ("branch", "*a*b", "a/ab", true),
        ("branch", "*a*b", "a/abc", false),
        ("branch", "ma?in", "main", false),
        ("branch", "ma?in", "ma?in", true),
        ("repo", "é", "É", false),
        ("branch", "**", "main", true),
        ("branch", "main*", "main", true),
    ] {
        assert_eq!(
            header_matches(key, pattern, value),
            expected,
            "{key} {pattern:?} {value:?}"
        );
    }
}

#[test]
fn template_header_filter_binds_before_admission_and_keeps_redelivery_idempotent() {
    let f = Fixture::new(60);
    let owner = "agent_47120287c700722b";
    f.catalog.add_named_agent(owner, "Owner");
    let mut request = f.request("watch");
    let mut manifest: serde_json::Value = serde_json::from_str(&request.manifest).unwrap();
    manifest["params"] = json!({"repo":{"type":"string","max_bytes":4096}});
    manifest["template"] = json!({"max_per_agent":10,"max_lifetime":"1d"});
    manifest["trigger"]["events"][0]["match"] = json!({"repo":"$params.repo"});
    request.manifest = manifest.to_string();
    f.rt.register_approved_package_fixture(&request.script, &request.manifest)
        .unwrap();
    for pattern in ["".to_owned(), "x".repeat(257)] {
        assert!(matches!(
            f.rt.instantiate("watch", 1, owner, &json!({"repo":pattern}), "1h"),
            Err(crate::templates::TemplateError::Refused(
                crate::templates::Refusal {
                    code: "param_out_of_bounds",
                    ..
                }
            ))
        ));
    }
    let first =
        f.rt.instantiate("watch", 1, owner, &json!({"repo":"owner/repo"}), "1h")
            .unwrap();
    let second =
        f.rt.instantiate("watch", 1, owner, &json!({"repo":"other/repo"}), "1h")
            .unwrap();
    assert_ne!(first["flow_id"], second["flow_id"]);
    let id = first["flow_id"].as_str().unwrap();
    let store = f.rt.store();
    let effective = store
        .read(|c| {
            let approved = install::approved(c, id)?.unwrap();
            effective_manifest(c, &store.event_manifests, &approved, id)
        })
        .unwrap();
    assert_eq!(
        effective.trigger.events.as_ref().unwrap()[0].header_match["repo"],
        "owner/repo"
    );
    let report = f.rt.admit_events(&[notice(1)]).unwrap();
    assert_eq!((report.admitted, report.filtered_out), (1, 1));
    let report = f.rt.admit_events(&[notice(1)]).unwrap();
    assert_eq!(
        (report.admitted, report.duplicate, report.filtered_out),
        (0, 1, 1)
    );
    f.rt.store()
        .read(|c| {
            let flow: String = c.query_row("SELECT flow_id FROM live_runs", [], |r| r.get(0))?;
            assert_eq!(flow, id);
            let receipts: i64 =
                c.query_row("SELECT COUNT(*) FROM event_receipts", [], |r| r.get(0))?;
            assert_eq!(receipts, 1);
            Ok(())
        })
        .unwrap();
}

#[test]
fn self_header_filters_admit_only_the_instance_owner() {
    let owner = "agent_47120287c700722b";
    for template in [false, true] {
        let f = Fixture::new(60);
        f.catalog.add_named_agent(owner, "Owner");
        let mut decl = f.catalog.event("plexus", "github_pr_changed", 1).unwrap();
        decl.headers.push("agent".into());
        f.catalog.set_event("plexus", "github_pr_changed", 1, decl);
        let request = f.request("watch-self");
        let mut manifest: serde_json::Value = serde_json::from_str(&request.manifest).unwrap();
        manifest["trigger"]["events"][0]["match"] = json!({"agent":"$self"});
        if template {
            manifest["params"] = json!({});
            manifest["template"] = json!({"max_per_agent":1,"max_lifetime":"1d"});
        }
        f.rt.register_approved_package_fixture(&request.script, &manifest.to_string())
            .unwrap();
        if template {
            f.rt.instantiate("watch-self", 1, owner, &json!({}), "1h")
                .unwrap();
        } else {
            f.rt.ensure_instance("watch-self", 1, owner, 1).unwrap();
        }

        for (index, agent) in [
            None,
            Some("agent_d1e7002e2c9b9f43"),
            Some("$self"),
            Some(owner),
        ]
        .into_iter()
        .enumerate()
        {
            let mut notice = notice(index as u64 + 1);
            if let Some(agent) = agent {
                notice.headers.insert("agent".into(), agent.into());
            }
            let report = f.rt.admit_events(&[notice]).unwrap();
            let expected = if agent == Some(owner) { (1, 0) } else { (0, 1) };
            assert_eq!(
                (report.admitted, report.filtered_out),
                expected,
                "template={template} header={agent:?}"
            );
        }
    }
}

#[test]
fn self_header_placeholder_must_be_the_whole_match_value() {
    let f = Fixture::new(60);
    let request = f.request("watch-self");
    for pattern in ["$self*", "prefix-$self"] {
        let mut manifest: serde_json::Value = serde_json::from_str(&request.manifest).unwrap();
        manifest["trigger"]["events"][0]["match"] = json!({"agent":pattern});
        let manifest = Manifest::decode(&manifest.to_string()).unwrap();
        assert!(matches!(
            manifest.check_for_intake(crate::manifest::IntakeKind::Package),
            Err(crate::manifest::ManifestError::Invalid { field, .. })
                if field == "trigger.events.match"
        ));
    }
}

#[test]
fn header_filters_skip_before_receipts_runs_backlog_and_rate() {
    let f = Fixture::new(1);
    let mut request = f.request("flow");
    let mut manifest: serde_json::Value = serde_json::from_str(&request.manifest).unwrap();
    manifest["trigger"]["events"][0]["match"] = json!({"repo":"OWNER/*", "branch":"main"});
    request.manifest = manifest.to_string();
    let installed = f.rt.install(&request).unwrap();
    f.rt.approve("flow", 1, &installed.code_hash, "test-approved")
        .unwrap();
    for n in 0..200 {
        let mut other = notice(n);
        other.headers.insert("repo".into(), "other/repo".into());
        other.headers.insert("branch".into(), "main".into());
        let report = f.rt.admit_events(&[other]).unwrap();
        assert_eq!(
            (
                report.filtered_out,
                report.matched,
                report.admitted,
                report.queued
            ),
            (1, 0, 0, 0)
        );
    }
    for (n, repo, branch) in [
        (200, Some("owner/repo"), None),
        (201, Some(""), Some("main")),
        (202, None, Some("main")),
        (203, Some("owner/repo"), Some("")),
        (204, Some("owner/repo"), Some("Main")),
    ] {
        let mut other = notice(n);
        other.headers.clear();
        if let Some(repo) = repo {
            other.headers.insert("repo".into(), repo.into());
        }
        if let Some(branch) = branch {
            other.headers.insert("branch".into(), branch.into());
        }
        assert_eq!(f.rt.admit_events(&[other]).unwrap().filtered_out, 1);
    }
    f.rt.store()
        .read(|c| {
            for table in [
                "event_receipts",
                "live_runs",
                "trigger_inbox",
                "rate_windows",
            ] {
                let count: i64 =
                    c.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r.get(0))?;
                assert_eq!(count, 0, "{table}");
            }
            Ok(())
        })
        .unwrap();
    let health = f.rt.flow_health().unwrap();
    assert_eq!(
        (
            health[0].filtered_out,
            health[0].event_backlog,
            health[0].event_overflow
        ),
        (205, 0, 0)
    );
    assert!(health[0].enabled);
    let mut accepted = notice(205);
    accepted
        .headers
        .insert("repo".into(), "owner/nested/repo".into());
    accepted.headers.insert("branch".into(), "main".into());
    assert_eq!(f.rt.admit_events(&[accepted.clone()]).unwrap().admitted, 1);
    assert_eq!(f.rt.admit_events(&[accepted]).unwrap().duplicate, 1);
    assert_eq!(f.rt.flow_health().unwrap()[0].filtered_out, 205);
}

#[test]
fn event_max_age_uses_publish_time_and_strict_boundary() {
    let f = Fixture::new(60);
    let mut value: serde_json::Value = serde_json::from_str(&f.request("flow").manifest).unwrap();
    value["trigger"]["events"][0]["max_age"] = json!("6h");
    let manifest = Manifest::parse(&value.to_string()).unwrap();
    let now = 30_000_000;
    for (published_at_ms, expected) in [
        (now - 21_600_001, true),
        (now - 21_600_000, false),
        (now - 21_599_999, false),
        (now, false),
        (now + 1, false),
        (0, false),
    ] {
        let mut event = notice(0);
        event.published_at_ms = published_at_ms;
        event
            .headers
            .insert("published_at_ms".into(), now.to_string());
        assert_eq!(
            stale(&manifest, &event, now).unwrap(),
            expected,
            "{published_at_ms}"
        );
    }
    let mut other_version = notice(0);
    other_version.subject = "ck.account.event.plexus.github_pr_changed.v2".into();
    assert!(!stale(&manifest, &other_version, now).unwrap());
    let unlimited = Manifest::parse(&f.request("flow").manifest).unwrap();
    assert!(!stale(&unlimited, &notice(0), now).unwrap());
}

#[test]
fn stale_backlog_never_charges_rate_windows_or_trips_the_breaker() {
    let f = Fixture::new(1);
    f.approve_max_age("flow", "6h");
    let mut expected_health = f.rt.flow_health().unwrap()[0].clone();
    for window in 0..3 {
        f.rt.config.clock.set(21_602_000 + window * 60_000);
        let notices: Vec<_> = (window * 100..(window + 1) * 100)
            .map(|n| notice(n as u64))
            .collect();
        let report = f.rt.admit_events(&notices).unwrap();
        assert_eq!(
            report,
            Report {
                stale_dropped: 100,
                ..Report::default()
            }
        );
        expected_health.stale_dropped += 100;
        assert_eq!(f.rt.flow_health().unwrap()[0], expected_health);
    }
    f.rt.store()
        .read(|c| {
            for table in [
                "event_receipts",
                "live_runs",
                "trigger_inbox",
                "rate_windows",
                "token_windows",
                "decision_cards",
            ] {
                let count: i64 =
                    c.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r.get(0))?;
                assert_eq!(count, 0, "{table}");
            }
            Ok(())
        })
        .unwrap();
    let mut fresh = notice(300);
    fresh.published_at_ms = 21_722_000;
    let report = f.rt.admit_events(&[fresh.clone()]).unwrap();
    assert_eq!(
        report,
        Report {
            matched: 1,
            admitted: 1,
            ..Report::default()
        }
    );
    f.rt.store()
        .read(|c| {
            let runs: Vec<String> = c
                .prepare("SELECT trigger_id FROM live_runs")?
                .query_map([], |r| r.get(0))?
                .collect::<rusqlite::Result<_>>()?;
            assert_eq!(runs, [fresh.trigger_id()]);
            let rate: (i64, i64, i64) = c.query_row(
                "SELECT SUM(runs),SUM(dispatches),SUM(saturated) FROM rate_windows",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )?;
            assert_eq!(rate, (1, 0, 0));
            Ok(())
        })
        .unwrap();
    let health = f.rt.flow_health().unwrap();
    assert_eq!((health[0].stale_dropped, health[0].filtered_out), (300, 0));
    assert!(health[0].enabled);
}

#[test]
fn missing_publish_time_uses_first_approval_cutoff_not_stale_counter() {
    let f = Fixture::new(1);
    f.approve_max_age("flow", "6h");
    f.rt.config.clock.set(30_000_000);
    let mut missing: serde_json::Value = serde_json::to_value(notice(0)).unwrap();
    missing.as_object_mut().unwrap().remove("published_at_ms");
    let missing: Notice = serde_json::from_value(missing).unwrap();
    assert_eq!(missing.published_at_ms, 0);
    assert_eq!(
        f.rt.admit_events(&[missing]).unwrap(),
        Report {
            skipped_before_install: 1,
            ..Report::default()
        }
    );
    let health = f.rt.flow_health().unwrap();
    assert_eq!(
        (health[0].skipped_before_install, health[0].stale_dropped),
        (1, 0)
    );
    f.rt.store()
        .read(|c| {
            for table in ["live_runs", "rate_windows", "event_receipts"] {
                let count: i64 =
                    c.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r.get(0))?;
                assert_eq!(count, 0, "{table}");
            }
            Ok(())
        })
        .unwrap();
}

#[test]
fn max_age_is_per_flow_and_backlog_is_rechecked_before_admission() {
    let f = Fixture::new(1);
    f.approve_max_age("flow", "1m");
    f.approve("unlimited");
    assert_eq!(
        f.rt.admit_events(&[notice(0), notice(1)]).unwrap().queued,
        2
    );
    f.rt.config.clock.set(61_001);
    assert_eq!(f.rt.drain_event_backlog().unwrap(), 1);
    let health = f.rt.flow_health().unwrap();
    assert_eq!(
        (
            health[0].flow_id.as_str(),
            health[0].stale_dropped,
            health[0].event_backlog
        ),
        ("flow", 1, 0)
    );
    assert_eq!(
        (
            health[1].flow_id.as_str(),
            health[1].stale_dropped,
            health[1].event_backlog
        ),
        ("unlimited", 0, 0)
    );
    let report = f.rt.admit_events(&[notice(2)]).unwrap();
    assert_eq!(
        (
            report.stale_dropped,
            report.matched,
            report.admitted,
            report.queued
        ),
        (1, 1, 0, 1)
    );
}

#[test]
fn waiting_catalog_event_preamble_defers_before_fetching_body() {
    let f = Fixture::new(60);
    let run = f.run_version(2);
    f.rt.store().write(|tx| {
        tx.execute("INSERT INTO catalog_installs(package,version,item_id,incarnation,code_hash,script,manifest,state_epoch,op_kinds,generation,installed,awaiting_local_check)
            SELECT 'catalog',version,'item','incarnation',code_hash,script,manifest,1,'[]',1,1,1
            FROM installs WHERE flow_id=?1", [&run.flow_id])?;
        tx.execute("UPDATE flows SET package='catalog',owner='agent' WHERE flow_id=?1", [&run.flow_id])?;
        tx.execute("INSERT INTO catalog_copies(flow_id,package,agent_id,intent,intent_seq,version,approved_via,serving_install_id)
            SELECT flow_id,'catalog','agent','on',1,approved_version,'catalog_install','catalog-install'
            FROM flows WHERE flow_id=?1", [&run.flow_id])?;
        Ok(())
    }).unwrap();
    f.reply(reply(), Settlement::Fulfilled);
    let manifest = Manifest::parse(&run.manifest).unwrap();
    assert!(matches!(
        f.rt.event_preamble(&run, &manifest).unwrap(),
        Preamble::Retry
    ));
    assert!(f.source.calls.lock().unwrap().is_empty());
    assert!(
        f.rt.fixture_state(&run.run_id)
            .unwrap()
            .event_bodies
            .is_empty()
    );
    f.rt.store()
        .write(|tx| {
            tx.execute("UPDATE catalog_installs SET awaiting_local_check=0", [])?;
            Ok(())
        })
        .unwrap();
    assert!(matches!(
        f.rt.event_preamble(&run, &manifest).unwrap(),
        Preamble::Ready(_)
    ));
    assert_eq!(f.source.calls.lock().unwrap().len(), 1);
}

#[test]
fn body_fetch_uses_notice_version() {
    for version in [1, 2, 3] {
        let f = Fixture::new(60);
        let run = f.run_version(version);
        f.reply(reply(), Settlement::Fulfilled);
        let manifest = Manifest::parse(&run.manifest).unwrap();
        let Preamble::Ready(trigger) = f.rt.event_preamble(&run, &manifest).unwrap() else {
            panic!("version {version} body preamble not ready")
        };
        let calls = f.source.calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        let args: serde_json::Value = serde_json::from_str(calls[0].args.as_str()).unwrap();
        assert_eq!(
            args,
            json!({"event_key":notice(0).event_key,
            "event_name":"github_pr_changed","version":version})
        );
        let event: serde_json::Value = serde_json::from_str(trigger.as_str()).unwrap();
        assert_eq!(event["event"]["version"], version);
        assert_eq!(event["event"]["body"], json!({"changed":true}));
    }
}

#[test]
fn v2_body_digest_is_checked_before_journaling() {
    let f = Fixture::new(60);
    let run = f.run_version(2);
    let mut changed = reply();
    changed["result"]["body"] = json!("{\"changed\": false}");
    f.reply(changed, Settlement::Fulfilled);
    let manifest = Manifest::parse(&run.manifest).unwrap();
    assert!(matches!(f.rt.event_preamble(&run, &manifest).unwrap(),
        Preamble::Failed { kind, .. } if kind == "event_body_mismatch"));
    assert!(
        f.rt.fixture_state(&run.run_id)
            .unwrap()
            .event_bodies
            .iter()
            .all(|record| matches!(
                record,
                crate::run_records::Body::EventBody { body: None, .. }
            ))
    );
}

#[test]
fn fanout_commits_atomically_and_only_matches_enabled_approved_flows() {
    let f = Fixture::new(60);
    f.approve("a");
    f.approve("b");
    f.approve("disabled");
    f.rt.disable_flow("disabled", &crate::Actor::Runtime, "test")
        .unwrap();
    f.rt.store().write(|tx| { tx.execute_batch("CREATE TRIGGER refuse_second BEFORE INSERT ON live_runs WHEN NEW.flow_id='b' BEGIN SELECT RAISE(ABORT,'second flow failed'); END;")?; Ok(()) }).unwrap();
    assert!(f.rt.admit_events(&[notice(0)]).is_err());
    let count: i64 =
        f.rt.store()
            .read(|c| Ok(c.query_row("SELECT COUNT(*) FROM live_runs", [], |r| r.get(0))?))
            .unwrap();
    assert_eq!(count, 0, "fan-out cannot partially commit");
    f.rt.store()
        .write(|tx| {
            tx.execute_batch("DROP TRIGGER refuse_second")?;
            Ok(())
        })
        .unwrap();
    assert_eq!(f.rt.admit_events(&[notice(0)]).unwrap().admitted, 2);
    assert_eq!(f.rt.admit_events(&[notice(0)]).unwrap().duplicate, 2);
    let mut other = notice(1);
    other.subject = "ck.account.event.plexus.github_pr_changed.v2".into();
    assert_eq!(f.rt.admit_events(&[other]).unwrap().matched, 0);
}

#[test]
fn backlog_is_bounded_overflow_is_reported_and_oldest_runs_first() {
    let f = Fixture::new(1);
    f.approve("flow");
    let notices: Vec<_> = (0..123).map(notice).collect();
    let report = f.rt.admit_events(&notices).unwrap();
    assert_eq!(
        (report.admitted, report.queued, report.overflow),
        (1, 120, 2)
    );
    assert_eq!(f.rt.admit_events(&notices).unwrap().duplicate, 123);
    let health = f.rt.flow_health().unwrap();
    assert_eq!(
        (health[0].event_backlog, health[0].event_overflow),
        (120, 2)
    );
    f.rt.config.clock.set(61_000);
    assert_eq!(f.rt.drain_event_backlog().unwrap(), 1);
    let trigger: String =
        f.rt.store()
            .read(|c| {
                Ok(c.query_row(
                    "SELECT trigger_id FROM live_runs ORDER BY admit_seq DESC LIMIT 1",
                    [],
                    |r| r.get(0),
                )?)
            })
            .unwrap();
    assert_eq!(trigger, notice(1).trigger_id());
    // A real flood fills the queue again every minute.
    let flood = |from: u64| {
        let report =
            f.rt.admit_events(&[notice(from), notice(from + 1)])
                .unwrap();
        assert_eq!((report.queued, report.overflow), (1, 1));
        f.rt.flow("flow").unwrap().unwrap().enabled
    };
    assert!(flood(200), "two saturated windows are not enough");
    f.rt.config.clock.set(121_000);
    assert_eq!(f.rt.drain_event_backlog().unwrap(), 1);
    assert!(!flood(300), "three saturated windows auto-disable");
}

/// The clock of a computer can be corrected backwards between two events.
#[test]
fn waiting_events_run_in_the_order_they_arrived_after_the_clock_is_put_back() {
    let f = Fixture::new(1);
    f.approve("flow");
    let draining = |on| {
        f.rt.store()
            .write(|tx| admission::set_draining(tx, on))
            .unwrap()
    };
    draining(true);
    f.rt.config.clock.set(3_000);
    assert_eq!(f.rt.admit_events(&[notice(0)]).unwrap().queued, 1);
    f.rt.config.clock.set(2_000);
    assert_eq!(f.rt.admit_events(&[notice(1)]).unwrap().queued, 1);
    draining(false);
    assert_eq!(f.rt.drain_event_backlog().unwrap(), 1);
    let trigger: String =
        f.rt.store()
            .read(|c| Ok(c.query_row("SELECT trigger_id FROM live_runs", [], |r| r.get(0))?))
            .unwrap();
    assert_eq!(trigger, notice(0).trigger_id());
}

#[test]
fn an_expired_instance_keeps_no_waiting_event_and_takes_no_new_one() {
    let f = Fixture::new(1);
    let owner = "agent_47120287c700722b";
    f.catalog.add_named_agent(owner, "Owner");
    let request = f.request("watch");
    let mut manifest: serde_json::Value = serde_json::from_str(&request.manifest).unwrap();
    manifest["params"] = json!({});
    manifest["template"] = json!({"max_per_agent":10,"max_lifetime":"1d"});
    f.rt.register_approved_package_fixture(&request.script, &manifest.to_string())
        .unwrap();
    let ask = || {
        f.rt.instantiate("watch", 1, owner, &json!({}), "1h")
            .unwrap()
    };
    let expires_at = ask()["expires_at"].as_i64().unwrap();
    let report = f.rt.admit_events(&[notice(0), notice(1)]).unwrap();
    assert_eq!((report.admitted, report.queued), (1, 1));
    f.approve("other");
    let report = f.rt.admit_events(&[notice(2), notice(3)]).unwrap();
    assert_eq!((report.admitted, report.queued), (1, 3));
    let waiting = |flow: &str| -> i64 {
        f.rt.store()
            .read(|c| {
                Ok(c.query_row(
                    "SELECT COUNT(*) FROM event_receipts e JOIN flows f USING(flow_id)
                     WHERE e.state='backlog' AND COALESCE(f.package,f.flow_id)=?1",
                    [flow],
                    |r| r.get(0),
                )?)
            })
            .unwrap()
    };
    assert_eq!((waiting("watch"), waiting("other")), (3, 1));

    // An event offered after the expiry doesn't join the ones still waiting.
    f.rt.config.clock.set(expires_at);
    let report = f.rt.admit_events(&[notice(4)]).unwrap();
    assert_eq!(
        (report.admitted, report.queued),
        (0, 1),
        "only the plain flow"
    );
    assert_eq!(waiting("watch"), 3);
    assert_eq!(f.rt.drain_event_backlog().unwrap(), 1);
    assert_eq!((waiting("watch"), waiting("other")), (0, 1));

    ask();
    f.rt.config.clock.set(expires_at + 60_000);
    assert_eq!(
        f.rt.drain_event_backlog().unwrap(),
        1,
        "only the plain flow"
    );
    let runs: i64 =
        f.rt.store()
            .read(|c| {
                Ok(c.query_row(
                    "SELECT COUNT(*) FROM trigger_inbox i JOIN flows f USING(flow_id) WHERE f.package='watch'",
                    [],
                    |r| r.get(0),
                )?)
            })
            .unwrap();
    assert_eq!(runs, 1, "the renewed instance runs no event from before");
}

/// A computer that slept past the end can get the renewal before the engine
/// looks at the queue again. More events wait here than one drain settles.
#[test]
fn a_renewed_instance_takes_over_no_waiting_event() {
    let owner = "agent_47120287c700722b";
    for ended_by_hand in [false, true] {
        let f = Fixture::new(1);
        f.catalog.add_named_agent(owner, "Owner");
        let request = f.request("watch");
        let mut manifest: serde_json::Value = serde_json::from_str(&request.manifest).unwrap();
        manifest["trigger"]["on_create"] = json!(true);
        manifest["params"] = json!({});
        manifest["template"] = json!({"max_per_agent":10,"max_lifetime":"1d"});
        f.rt.register_approved_package_fixture(&request.script, &manifest.to_string())
            .unwrap();
        let ask = || f.rt.instantiate("watch", 1, owner, &json!({}), "1h");
        let first = ask().unwrap();
        let id = first["flow_id"].as_str().unwrap();
        f.approve("other");
        let report = f.rt.admit_events(&[notice(0), notice(1)]).unwrap();
        assert_eq!((report.admitted, report.queued), (1, 3));
        f.rt.store()
            .write(|tx| {
                tx.execute(
                    "INSERT INTO event_receipts(flow_id,subject,event_key,notice,state,received_at)
                     WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<200)
                     SELECT e.flow_id,e.subject,'copy-'||n.x,e.notice,e.state,e.received_at
                     FROM event_receipts e CROSS JOIN n WHERE e.flow_id=?1 AND e.event_key=?2",
                    params![id, notice(0).event_key],
                )?;
                Ok(())
            })
            .unwrap();
        let waiting = |flow: &str| -> i64 {
            f.rt.store()
                .read(|c| {
                    Ok(c.query_row(
                        "SELECT COUNT(*) FROM event_receipts WHERE state='backlog' AND flow_id=?1",
                        [flow],
                        |r| r.get(0),
                    )?)
                })
                .unwrap()
        };
        assert_eq!((waiting(id), waiting("other")), (202, 1));

        let now = if ended_by_hand {
            f.rt.end_instance(id).unwrap();
            61_000
        } else {
            first["expires_at"].as_i64().unwrap()
        };
        f.rt.config.clock.set(now);
        // A renewal that fails leaves the queue as it was.
        let draining = |on| {
            f.rt.store()
                .write(|tx| admission::set_draining(tx, on))
                .unwrap()
        };
        draining(true);
        assert!(ask().is_err());
        assert_eq!((waiting(id), waiting("other")), (202, 1));
        draining(false);
        assert_eq!(ask().unwrap()["flow_id"], id);
        assert_eq!((waiting(id), waiting("other")), (0, 1));

        // The creation run took this minute's only run, so a new event waits.
        assert_eq!(f.rt.admit_events(&[notice(5)]).unwrap().queued, 2);
        f.rt.config.clock.set(now + 60_000);
        assert_eq!(f.rt.drain_event_backlog().unwrap(), 2);
        let events: Vec<String> =
            f.rt.store()
                .read(|c| {
                    Ok(c.prepare(
                        "SELECT trigger_id FROM trigger_inbox
                         WHERE flow_id=?1 AND trigger_id NOT LIKE 'created:%'",
                    )?
                    .query_map([id], |r| r.get(0))?
                    .collect::<rusqlite::Result<_>>()?)
                })
                .unwrap();
        assert_eq!(events, [notice(5).trigger_id()]);
    }
}

/// A laptop that was off for some days gets all its events at once.
#[test]
fn working_off_a_burst_of_events_does_not_pause_the_flow() {
    let f = Fixture::new(60);
    f.approve("flow");
    let burst: Vec<_> = (0..180).map(notice).collect();
    let report = f.rt.admit_events(&burst).unwrap();
    assert_eq!(
        (report.admitted, report.queued, report.overflow),
        (60, 120, 0)
    );
    let mut extra = Some(notice(180));
    for (minute, admitted) in [(1, 60), (2, 60), (3, 1)] {
        f.rt.config.clock.set(minute * 60_000 + 1_000);
        assert_eq!(f.rt.drain_event_backlog().unwrap(), admitted);
        assert_eq!(f.rt.drain_event_backlog().unwrap(), 0);
        // One more event arrives while others still wait.
        if let Some(notice) = extra.take() {
            assert_eq!(f.rt.admit_events(&[notice]).unwrap().queued, 1);
        }
    }
    assert!(f.rt.flow("flow").unwrap().unwrap().enabled);
    let (runs, saturated): (i64, i64) =
        f.rt.store()
            .read(|c| {
                Ok(c.query_row(
                    "SELECT (SELECT COUNT(*) FROM live_runs),(SELECT COUNT(*) FROM rate_windows WHERE saturated=1)",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )?)
            })
            .unwrap();
    assert_eq!((runs, saturated), (181, 0));
}

#[test]
fn blocked_flows_do_not_hold_back_the_events_of_another_flow() {
    let f = Fixture::new(60);
    let draining = |on| {
        f.rt.store()
            .write(|tx| admission::set_draining(tx, on))
            .unwrap()
    };
    f.approve("a");
    f.approve("b");
    draining(true);
    let older: Vec<_> = (0..120).map(notice).collect();
    assert_eq!(f.rt.admit_events(&older).unwrap().queued, 240);
    f.approve("c");
    assert_eq!(f.rt.admit_events(&[notice(500)]).unwrap().queued, 1);
    draining(false);
    // Both older flows use up this minute's runs and still have events that
    // are older than the one of the third flow.
    assert_eq!(f.rt.drain_event_backlog().unwrap(), 121);
    let last: String =
        f.rt.store()
            .read(|c| {
                Ok(c.query_row(
                    "SELECT flow_id FROM live_runs ORDER BY admit_seq DESC LIMIT 1",
                    [],
                    |r| r.get(0),
                )?)
            })
            .unwrap();
    assert_eq!(last, "c");
    assert_eq!(f.rt.drain_event_backlog().unwrap(), 0);
}

#[test]
fn an_approval_time_in_the_future_loses_no_events() {
    const DAY: i64 = 24 * 3_600_000;
    let f = Fixture::new(60);
    // The clock is a day ahead while the flow is approved, then it is put back.
    f.rt.config.clock.set(1_000 + DAY);
    f.approve("flow");
    f.rt.config.clock.set(1_000);
    let mut undated = notice(9);
    undated.published_at_ms = 0;
    let report = f.rt.admit_events(&[notice(0), undated]).unwrap();
    assert_eq!((report.admitted, report.skipped_before_install), (1, 1));
    // When the clock has passed the time it showed during the approval, an
    // event from before that time still counts.
    f.rt.config.clock.set(1_000 + 2 * DAY);
    let mut older = notice(2);
    older.published_at_ms = 999;
    let report = f.rt.admit_events(&[notice(1), older]).unwrap();
    assert_eq!((report.admitted, report.skipped_before_install), (1, 1));
}

/// The time of a batch is read before it waits for the store. A flow approved in
/// between is some milliseconds ahead of it, although nobody touched the clock.
#[test]
fn an_approval_during_a_batch_keeps_its_time() {
    let f = Fixture::new(60);
    f.rt.config.clock.set(2_005);
    f.approve("flow");
    f.rt.config.clock.set(2_000);
    // Published before the approval.
    let report = f.rt.admit_events(&[notice(0)]).unwrap();
    assert_eq!((report.admitted, report.skipped_before_install), (0, 1));
    let first: i64 =
        f.rt.store()
            .read(|c| {
                Ok(c.query_row(
                    "SELECT first_approved_at FROM flows WHERE flow_id='flow'",
                    [],
                    |r| r.get(0),
                )?)
            })
            .unwrap();
    assert_eq!(first, 2_005);
}

#[test]
fn receipts_keep_eight_days_and_prune_by_index_with_tombstone_dedup() {
    let f = Fixture::new(60);
    f.approve("flow");
    f.rt.admit_events(&[notice(0)]).unwrap();
    let id: String =
        f.rt.store()
            .read(|c| Ok(c.query_row("SELECT run_id FROM live_runs", [], |r| r.get(0))?))
            .unwrap();
    f.rt.cancel(&id, "test").unwrap();
    f.rt.prune(2_000, 0).unwrap();
    assert_eq!(
        f.rt.store()
            .write(|tx| prune_receipts(tx, 1_000 + 8 * 24 * 60 * 60 * 1000 - 1))
            .unwrap(),
        0
    );
    assert_eq!(
        f.rt.store()
            .write(|tx| prune_receipts(tx, 1_000 + 8 * 24 * 60 * 60 * 1000))
            .unwrap(),
        1
    );
    assert_eq!(f.rt.admit_events(&[notice(0)]).unwrap().duplicate, 1);
    let plan: Vec<String> =
        f.rt.store()
            .read(|c| {
                Ok(
                    c.prepare(&format!("EXPLAIN QUERY PLAN {EXPIRED_RECEIPTS}"))?
                        .query_map([1], |r| r.get(3))?
                        .collect::<rusqlite::Result<_>>()?,
                )
            })
            .unwrap();
    assert_eq!(
        plan.len(),
        1,
        "a sort would read every expired one: {plan:?}"
    );
    assert!(plan[0].starts_with("SEARCH"), "{plan:?}");
    assert!(plan[0].contains("event_receipts_retention"), "{plan:?}");
}

#[test]
fn a_batch_of_expired_receipts_starts_with_the_oldest() {
    let f = Fixture::new(60);
    f.approve("flow");
    let receipts = crate::retention::BATCH as i64 + 10;
    f.rt.store()
        .write(|tx| {
            // The first one stored is the youngest.
            for n in 0..receipts {
                tx.execute(
                    "INSERT INTO event_receipts(flow_id,subject,event_key,notice,state,received_at)
                     VALUES('flow','subject',?1,'{}','refused',?2)",
                    rusqlite::params![format!("key-{n}"), receipts - n],
                )?;
            }
            // Expired too, but a waiting event is never deleted.
            tx.execute(
                "INSERT INTO event_receipts(flow_id,subject,event_key,notice,state,received_at)
                 VALUES('flow','subject','waiting','{}','backlog',0)",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    let now = receipts + RECEIPT_RETENTION_MS;
    let prune = || f.rt.store().write(|tx| prune_receipts(tx, now)).unwrap();
    assert_eq!(prune(), crate::retention::BATCH);
    let left: Vec<i64> =
        f.rt.store()
            .read(|c| {
                Ok(
                    c.prepare("SELECT received_at FROM event_receipts ORDER BY received_at")?
                        .query_map([], |r| r.get(0))?
                        .collect::<rusqlite::Result<_>>()?,
                )
            })
            .unwrap();
    let mut youngest: Vec<i64> = (receipts - 9..=receipts).collect();
    youngest.insert(0, 0);
    assert_eq!(left, youngest);
    assert_eq!(prune(), 10);
    assert_eq!(prune(), 0);
}

#[test]
fn event_body_resolver_must_be_query() {
    let f = Fixture::new(60);
    f.catalog.set_op(
        "plexus",
        basal_host::catalog::EVENT_BODY_OP,
        OpDecl {
            kind: Some(OpKind::Mutate),
            cause_echo: false,
            shell_capable: false,
        },
    );
    assert!(matches!(
        f.rt.install(&f.request("flow")),
        Err(crate::InstallError::ResolveOpNotQuery { .. })
    ));
}

#[test]
fn event_body_resolver_must_be_granted() {
    let f = Fixture::new(60);
    let mut request = f.request("flow");
    let mut manifest: serde_json::Value = serde_json::from_str(&request.manifest).unwrap();
    manifest["ops"] = json!([]);
    request.manifest = manifest.to_string();
    assert!(matches!(
        f.rt.install(&request),
        Err(crate::InstallError::EventBodyOpNotGranted { .. })
    ));
}

#[test]
fn body_bytes_are_hashed_independently() {
    let mut changed = reply();
    changed["result"]["body"] = json!("{\"changed\":false}");
    assert_eq!(
        verify_body(&notice(0), &changed),
        Err("event_body_mismatch")
    );
}
#[test]
fn reply_digest_must_match_notice() {
    let mut changed = reply();
    changed["result"]["digest"] = json!("0".repeat(64));
    assert_eq!(
        verify_body(&notice(0), &changed),
        Err("event_body_mismatch")
    );
}
#[test]
fn notice_digest_must_match_body() {
    let mut changed = notice(0);
    changed.digest = "0".repeat(64);
    assert_eq!(verify_body(&changed, &reply()), Err("event_body_mismatch"));
}
#[test]
fn digest_spelling_is_exact_and_only_notice_prefix_is_normalized() {
    let mut n = notice(0);
    n.digest = format!("sha256:{}", n.digest);
    assert_eq!(verify_body(&n, &reply()).unwrap(), BODY.as_bytes());
    for digest in [
        format!("sha256:{}", notice(0).digest),
        notice(0).digest.to_uppercase(),
        format!(" {}", notice(0).digest),
    ] {
        let mut changed = reply();
        changed["result"]["digest"] = json!(digest);
        assert_eq!(
            verify_body(&notice(0), &changed),
            Err("event_body_mismatch")
        );
    }
}

#[test]
fn body_is_journaled_before_script_and_replay_never_calls_live() {
    let f = Fixture::new(60);
    let run = f.run();
    f.reply(reply(), Settlement::Fulfilled);
    let manifest = Manifest::parse(&run.manifest).unwrap();
    let Preamble::Ready(first) = f.rt.event_preamble(&run, &manifest).unwrap() else {
        panic!("body preamble not ready")
    };
    let state = f.rt.fixture_state(&run.run_id).unwrap();
    assert!(
        matches!(state.event_bodies.last(), Some(crate::run_records::Body::EventBody { body: Some(body), .. }) if body.as_bytes() == BODY.as_bytes())
    );
    let Preamble::Ready(replay) = f.rt.event_preamble(&run, &manifest).unwrap() else {
        panic!("replay not ready")
    };
    assert_eq!(first, replay);
    let event: serde_json::Value = serde_json::from_str(first.as_str()).unwrap();
    assert_eq!(event["event"]["body"], json!({"changed":true}));
    let calls = f.source.calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].flow_id, "flow");
    assert_eq!(
        calls[0].kind,
        CallKind::Op {
            module: "plexus".into(),
            op: basal_host::catalog::EVENT_BODY_OP.into()
        }
    );
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(calls[0].args.as_str()).unwrap(),
        json!({"event_key":notice(0).event_key,"event_name":"github_pr_changed","version":1})
    );
}

#[test]
fn each_events_get_refusal_preserves_its_failure_kind() {
    for code in [
        "event_not_visible",
        "event_name_mismatch",
        "invalid_request",
        "flow_scope_required",
        "flow_carrier_not_admitted",
        "events_get_carrier_refused",
        "flow_audience_mismatch",
        "flow_audience_excludes_repository",
        "flow_unknown",
        "flow_not_approved",
        "flow_audience_conflict",
        "arguments_invalid",
        "unknown_refusal",
        "tool_schema_changed",
    ] {
        let f = Fixture::new(60);
        let run = f.run();
        f.reply(json!({"error":{"code":code}}), Settlement::Rejected);
        let Preamble::Failed { kind, .. } =
            f.rt.event_preamble(&run, &Manifest::parse(&run.manifest).unwrap())
                .unwrap()
        else {
            panic!("refusal {code} was not terminal")
        };
        assert_eq!(kind, code);
        assert_eq!(f.source.calls.lock().unwrap().len(), 1);
    }
}

#[test]
fn provider_retryability_field_overrides_legacy_classification() {
    for code in [
        "invalid_request",
        "event_not_visible",
        "event_name_mismatch",
        "events_get_carrier_refused",
        "flow_audience_mismatch",
        "flow_audience_excludes_repository",
        "flow_unknown",
        "flow_not_approved",
        "flow_audience_conflict",
        "arguments_invalid",
        "tool_schema_changed",
        "tool_disabled",
        "tool_semantics_changed",
        "tool_unavailable",
        "capability_not_admitted",
        "unknown_tool",
        "unknown_user_command",
        "user_command_not_admitted",
        "call_mode_unsupported",
        "withdraw_not_permitted",
        "withdraw_carrier_required",
        "withdraw_carrier_mismatch",
        "withdraw_scope_mismatch",
        "principal_denied",
    ] {
        let mut refusal = json!({"error":{
            "code":code,"transmission":"not_sent","cause":{"code":"unavailable"}
        }});
        assert!(!transient_body_refusal(&refusal), "{code}");
        refusal["error"]["retryable"] = json!(true);
        assert!(transient_body_refusal(&refusal), "{code}");
    }
    for code in [
        "flow_audience_unavailable",
        "store_failure",
        "resource_exhausted",
        "module_warming",
        "module_reloading",
        "event_not_yet_available",
        "scope_not_synced",
        "target_unavailable",
        "module_timeout",
    ] {
        let mut refusal = json!({"error":{"code":code}});
        assert!(transient_body_refusal(&refusal), "{code}");
        refusal["error"]["retryable"] = json!(false);
        assert!(!transient_body_refusal(&refusal), "{code}");
    }
    let mut unknown = json!({"error":{"code":"future_refusal"}});
    assert!(!transient_body_refusal(&unknown));
    unknown["error"]["retryable"] = json!(true);
    assert!(transient_body_refusal(&unknown));
    unknown["error"]["retryable"] = json!("true");
    assert!(!transient_body_refusal(&unknown));
}

#[test]
fn unsent_unknown_refusal_needs_an_unavailable_or_timeout_cause() {
    for cause in [
        json!({"code":"unavailable"}),
        json!({"code":"module_timeout"}),
        json!("{\"code\":\"unavailable\",\"message\":\"route unavailable or timed out\"}"),
        json!("route timed out"),
        json!("route timeout"),
    ] {
        let mut refusal = json!({"error":{
            "code":"future_refusal","transmission":"not_sent","cause":cause
        }});
        assert!(transient_body_refusal(&refusal), "{cause}");
        refusal["error"]["transmission"] = json!("sent");
        assert!(!transient_body_refusal(&refusal), "{cause}");
    }
    assert!(!transient_body_refusal(&json!({"error":{
        "code":"future_refusal","transmission":"not_sent","cause":{"code":"denied"}
    }})));
    assert!(transient_body_refusal(&json!({"error":{
        "code":"flow_audience_unavailable","cause":"malformed core reply"
    }})));
}

#[test]
fn transient_provider_refusal_retries_then_delivers_the_body() {
    let f = Fixture::new(60);
    let run = f.run();
    let manifest = Manifest::parse(&run.manifest).unwrap();
    f.reply(
        json!({"error":{
            "code":"flow_audience_unavailable",
            "message":"flow audience unavailable",
            "transmission":"not_sent",
            "cause":"{\"code\":\"unavailable\",\"message\":\"route unavailable or timed out\"}"
        }}),
        Settlement::Rejected,
    );
    assert!(matches!(
        f.rt.event_preamble(&run, &manifest).unwrap(),
        Preamble::Retry
    ));
    assert!(f.rt.startable().unwrap().is_empty());
    let retry_at: i64 =
        f.rt.saved_event_body(&run.run_id)
            .unwrap()
            .unwrap()
            .2
            .unwrap();
    f.reply(reply(), Settlement::Fulfilled);
    assert!(matches!(
        f.rt.event_preamble(&run, &manifest).unwrap(),
        Preamble::Retry
    ));
    assert_eq!(f.source.calls.lock().unwrap().len(), 1);
    f.rt.config.clock.set(retry_at);
    let Preamble::Ready(trigger) = f.rt.event_preamble(&run, &manifest).unwrap() else {
        panic!("body was not delivered after the provider recovered")
    };
    let trigger: serde_json::Value = serde_json::from_str(trigger.as_str()).unwrap();
    assert_eq!(trigger["event"]["body"], json!({"changed":true}));
    let calls = f.source.calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].attempt, 1);
    assert_eq!(calls[1].attempt, 2);
}

/// Plexus refuses this way, without a retryable flag, until the event record
/// has replicated to this computer.
fn event_not_yet_available() -> serde_json::Value {
    json!({"error":{
        "code":"event_not_yet_available",
        "message":"event record has not reached this computer yet"
    }})
}

#[test]
fn event_not_yet_available_retries_then_delivers_the_body() {
    let f = Fixture::new(60);
    let run = f.run();
    let manifest = Manifest::parse(&run.manifest).unwrap();
    f.reply(event_not_yet_available(), Settlement::Rejected);
    assert!(matches!(
        f.rt.event_preamble(&run, &manifest).unwrap(),
        Preamble::Retry
    ));
    let retry_at: i64 =
        f.rt.saved_event_body(&run.run_id)
            .unwrap()
            .unwrap()
            .2
            .unwrap();
    assert!(retry_at > f.rt.config.clock.now_ms());
    f.rt.config.clock.set(retry_at);
    f.reply(reply(), Settlement::Fulfilled);
    let Preamble::Ready(trigger) = f.rt.event_preamble(&run, &manifest).unwrap() else {
        panic!("body was not delivered once the event record arrived")
    };
    let trigger: serde_json::Value = serde_json::from_str(trigger.as_str()).unwrap();
    assert_eq!(trigger["event"]["body"], json!({"changed":true}));
    let calls = f.source.calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[1].attempt, 2);
}

#[test]
fn plexus_public_check_pending_retries_the_event_read() {
    let f = Fixture::new(60);
    let run = f.run();
    let manifest = Manifest::parse(&run.manifest).unwrap();
    let pending = serde_json::from_str(include_str!(
        "../../../test-vectors/plexus-events-get-v1-pretag/public-check-pending.json"
    ))
    .unwrap();
    f.reply(pending, Settlement::Rejected);
    assert!(matches!(
        f.rt.event_preamble(&run, &manifest).unwrap(),
        Preamble::Retry
    ));
    let retry_at =
        f.rt.saved_event_body(&run.run_id)
            .unwrap()
            .unwrap()
            .2
            .unwrap();
    f.reply(reply(), Settlement::Fulfilled);
    assert!(matches!(
        f.rt.event_preamble(&run, &manifest).unwrap(),
        Preamble::Retry
    ));
    assert_eq!(f.source.calls.lock().unwrap().len(), 1);
    f.rt.config.clock.set(retry_at);
    let Preamble::Ready(trigger) = f.rt.event_preamble(&run, &manifest).unwrap() else {
        panic!("the event body was not delivered after the public check succeeded")
    };
    let trigger: serde_json::Value = serde_json::from_str(trigger.as_str()).unwrap();
    assert_eq!(trigger["event"]["body"], json!({"changed":true}));
    let calls = f.source.calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[1].attempt, 2);
}

#[test]
fn event_not_yet_available_until_the_deadline_fails_the_run_and_warns_once() {
    let f = Fixture::new(60);
    let run = f.run();
    let mut worker = crate::test_support::ScriptedWorker::new(vec![]);
    let logs = CapturedLogs::default();
    // Retry times grow with backoff and are capped at the run deadline, so the
    // refusals reach the deadline within a bounded number of fetches.
    let mut fetches = 0;
    loop {
        assert!(fetches < 64, "backoff never reached the run deadline");
        f.reply(event_not_yet_available(), Settlement::Rejected);
        let end = f.rt.activate(&run.run_id, &mut worker).unwrap();
        assert!(matches!(end, crate::ActivationEnd::Requeued), "{end:?}");
        fetches += 1;
        let retry_at =
            f.rt.saved_event_body(&run.run_id)
                .unwrap()
                .unwrap()
                .2
                .unwrap();
        f.rt.config.clock.set(retry_at);
        let deadline = f.rt.run(&run.run_id).unwrap().deadline_at.unwrap();
        if retry_at >= deadline {
            break;
        }
    }
    assert!(fetches > 1, "the refusal was not retried");
    assert_eq!(f.source.calls.lock().unwrap().len(), fetches);
    assert_eq!(f.rt.enforce_deadlines().unwrap(), [run.run_id.as_str()]);

    let failed = f.rt.run(&run.run_id).unwrap();
    assert_eq!(failed.state, crate::RunState::Failed);
    assert_eq!(
        failed.error_kind.as_deref(),
        Some("event_not_yet_available")
    );
    assert_eq!(
        failed.error_detail,
        Some(event_not_yet_available().to_string())
    );
    assert!(worker.sent.is_empty(), "the script must not have started");
    let events = logs.0.lock().unwrap();
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(events[0].0, tracing::Level::WARN);
    for field in [
        "flow_id=flow",
        "event_name=github_pr_changed",
        "reason=\"event_not_yet_available\"",
        "event body fetch was refused",
    ] {
        assert!(
            events[0].1.contains(field),
            "missing {field}: {:?}",
            events[0]
        );
    }
}

#[test]
fn provider_retry_after_is_a_floor_but_never_outlasts_the_deadline() {
    for (floor, expected) in [(100, 2_000), (5_000, 6_000), (u64::MAX, 10_000)] {
        let f = Fixture::new(60);
        let mut run = f.run();
        run.deadline_at = Some(10_000);
        f.reply(
            json!({"error":{"code":"resource_exhausted","retryable":true,"retry_after_ms":floor}}),
            Settlement::Fulfilled,
        );
        assert!(matches!(
            f.rt.event_preamble(&run, &Manifest::parse(&run.manifest).unwrap())
                .unwrap(),
            Preamble::Retry
        ));
        let retry_at: i64 =
            f.rt.saved_event_body(&run.run_id)
                .unwrap()
                .unwrap()
                .2
                .unwrap();
        assert_eq!(retry_at, expected);
    }
}

#[test]
fn provider_body_retries_preserve_the_last_code_at_the_deadline() {
    let f = Fixture::new(60);
    let mut run = f.run();
    run.deadline_at = Some(4_500);
    let manifest = Manifest::parse(&run.manifest).unwrap();
    for code in ["store_failure", "flow_audience_unavailable"] {
        f.reply(json!({"error":{"code":code}}), Settlement::Rejected);
        assert!(matches!(
            f.rt.event_preamble(&run, &manifest).unwrap(),
            Preamble::Retry
        ));
        let retry_at: i64 =
            f.rt.saved_event_body(&run.run_id)
                .unwrap()
                .unwrap()
                .2
                .unwrap();
        f.rt.config.clock.set(retry_at);
    }
    f.source
        .replies
        .lock()
        .unwrap()
        .push(Err(TransportError::unsent("still offline")));
    assert!(matches!(
        f.rt.event_preamble(&run, &manifest).unwrap(),
        Preamble::Retry
    ));
    let retry_at: i64 =
        f.rt.saved_event_body(&run.run_id)
            .unwrap()
            .unwrap()
            .2
            .unwrap();
    assert_eq!(retry_at, 4_500);
    f.rt.config.clock.set(retry_at);
    let Preamble::Failed { kind, detail } = f.rt.event_preamble(&run, &manifest).unwrap() else {
        panic!("body retry did not fail at the deadline")
    };
    assert_eq!(kind, "flow_audience_unavailable");
    assert!(detail.contains("flow_audience_unavailable"));
    assert_eq!(f.source.calls.lock().unwrap().len(), 3);
}

#[test]
fn body_refusal_migration_preserves_existing_fetch_journal() {
    let c = crate::sqlite::open_in_memory().unwrap();
    c.execute_batch("PRAGMA foreign_keys=ON").unwrap();
    for migration in crate::schema::MIGRATIONS.iter().filter(|m| m.version < 46) {
        c.execute_batch(migration.statements).unwrap();
    }
    c.execute_batch(r#"
        INSERT INTO flows(flow_id,created_at) VALUES ('f',1);
        INSERT INTO runs(run_id,flow_id,trigger_id,attempt,trigger,script,manifest,code_hash,state,admitted_at)
        VALUES ('r','f','t',1,'{}','return 1','{}',zeroblob(32),'pending',1);
        INSERT INTO event_body_journal(run_id,body,digest,attempt,retry_at)
        VALUES ('r',X'6162','digest',3,4000);
    "#).unwrap();
    c.execute_batch(
        crate::schema::MIGRATIONS
            .iter()
            .find(|m| m.version == 46)
            .unwrap()
            .statements,
    )
    .unwrap();
    let saved: (Vec<u8>, String, i64, i64, Option<String>) = c.query_row(
        "SELECT body,digest,attempt,retry_at,last_provider_refusal FROM event_body_journal WHERE run_id='r'", [],
        |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?)),
    ).unwrap();
    assert_eq!(saved, (b"ab".to_vec(), "digest".into(), 3, 4_000, None));
}

#[test]
fn provider_refusal_returning_at_the_deadline_keeps_its_code() {
    let f = Fixture::new(60);
    let mut run = f.run();
    run.deadline_at = Some(2_000);
    let clock = f.rt.config.clock.clone();
    *f.source.on_call.lock().unwrap() = Some(Box::new(move || clock.set(2_000)));
    f.reply(
        json!({"error":{"code":"store_failure"}}),
        Settlement::Rejected,
    );
    assert!(matches!(
        f.rt.event_preamble(&run, &Manifest::parse(&run.manifest).unwrap()).unwrap(),
        Preamble::Failed { kind, .. } if kind == "store_failure"
    ));
}

#[test]
fn transient_provider_warning_is_logged_once_across_retries() {
    let f = Fixture::new(60);
    let run = f.run();
    let manifest = Manifest::parse(&run.manifest).unwrap();
    let logs = CapturedLogs::default();
    {
        for code in [
            "store_failure",
            "flow_audience_unavailable",
            "module_warming",
        ] {
            f.reply(json!({"error":{"code":code}}), Settlement::Rejected);
            assert!(matches!(
                f.rt.event_preamble(&run, &manifest).unwrap(),
                Preamble::Retry
            ));
            let retry_at: i64 =
                f.rt.saved_event_body(&run.run_id)
                    .unwrap()
                    .unwrap()
                    .2
                    .unwrap();
            f.rt.config.clock.set(retry_at);
        }
    }
    let events = logs.0.lock().unwrap();
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(events[0].0, tracing::Level::WARN);
    for field in [
        "flow_id=flow",
        "provider=plexus",
        "event_name=github_pr_changed",
        "reason=\"store_failure\"",
        "event body fetch was refused",
    ] {
        assert!(
            events[0].1.contains(field),
            "missing {field}: {:?}",
            events[0]
        );
    }
    assert!(events[0].1.contains(&format!("run_id={}", run.run_id)));
}

#[test]
fn unavailable_body_is_deferred_with_backoff_until_deadline() {
    let f = Fixture::new(60);
    let mut run = f.run();
    run.deadline_at = Some(10_000);
    f.source
        .replies
        .lock()
        .unwrap()
        .push(Err(TransportError::unsent("source offline")));
    let manifest = Manifest::parse(&run.manifest).unwrap();
    assert!(matches!(
        f.rt.event_preamble(&run, &manifest).unwrap(),
        Preamble::Retry
    ));
    assert!(f.rt.startable().unwrap().is_empty());
    let first: i64 =
        f.rt.saved_event_body(&run.run_id)
            .unwrap()
            .unwrap()
            .2
            .unwrap();
    f.rt.config.clock.set(first);
    f.source
        .replies
        .lock()
        .unwrap()
        .push(Err(TransportError::unsent("source offline")));
    assert!(matches!(
        f.rt.event_preamble(&run, &manifest).unwrap(),
        Preamble::Retry
    ));
    let second: i64 =
        f.rt.saved_event_body(&run.run_id)
            .unwrap()
            .unwrap()
            .2
            .unwrap();
    assert!(second - first > first - 1_000);
    f.rt.config.clock.set(10_000);
    assert!(
        matches!(f.rt.event_preamble(&run,&manifest).unwrap(), Preamble::Failed {kind,..} if kind == "deadline")
    );
    assert_eq!(f.source.calls.lock().unwrap().len(), 2);
}

#[test]
fn event_body_bind_refusal_fails_run_before_script_and_warns() {
    let f = Fixture::new(60);
    let run = f.run();
    let refusal = json!({
        "code":"scope_owner_mismatch",
        "message":"provider does not accept a Basal-owned scope"
    });
    f.reply(refusal.clone(), Settlement::Rejected);
    let mut worker = crate::test_support::ScriptedWorker::new(vec![]);
    let logs = CapturedLogs::default();
    let end = f.rt.activate(&run.run_id, &mut worker).unwrap();
    assert!(
        matches!(end, crate::ActivationEnd::Failed { .. }),
        "{end:?}"
    );
    let failed = f.rt.run(&run.run_id).unwrap();
    assert_eq!(failed.state, crate::RunState::Failed);
    assert_eq!(failed.error_kind.as_deref(), Some("scope_owner_mismatch"));
    assert_eq!(failed.error_detail, Some(refusal.to_string()));
    assert!(worker.sent.is_empty(), "the script must not have started");
    let events = logs.0.lock().unwrap();
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(events[0].0, tracing::Level::WARN);
    for field in [
        "flow_id=flow",
        "event_name=github_pr_changed",
        "reason=\"scope_owner_mismatch\"",
    ] {
        assert!(
            events[0].1.contains(field),
            "missing {field}: {:?}",
            events[0]
        );
    }
}

#[test]
fn repeated_event_body_readiness_refusal_survives_run_deadline_and_warns_once() {
    use basal_host::flow_refusal::{FlowRefusal, RefusalReason};

    let f = Fixture::new(60);
    let run = f.run();
    let mut refusal = FlowRefusal::new(
        RefusalReason::TargetFlowUnsupported,
        "plexus",
        basal_host::catalog::EVENT_BODY_OP,
    );
    refusal.message = Some("target has not finished registering".into());
    *f.source.readiness_refusal.lock().unwrap() = Some(refusal);
    let mut worker = crate::test_support::ScriptedWorker::new(vec![]);
    let logs = CapturedLogs::default();
    for _ in 0..2 {
        let end = f.rt.activate(&run.run_id, &mut worker).unwrap();
        assert!(matches!(end, crate::ActivationEnd::Requeued), "{end:?}");
        let saved = f.rt.saved_event_body(&run.run_id).unwrap().unwrap();
        f.rt.config.clock.set(saved.2.unwrap());
    }
    let deadline = f.rt.run(&run.run_id).unwrap().deadline_at.unwrap();
    f.rt.config.clock.set(deadline);
    assert_eq!(f.rt.enforce_deadlines().unwrap(), [run.run_id.as_str()]);

    let failed = f.rt.run(&run.run_id).unwrap();
    assert_eq!(failed.state, crate::RunState::Failed);
    assert_eq!(
        failed.error_kind.as_deref(),
        Some("target_flow_unsupported")
    );
    assert!(
        failed
            .error_detail
            .unwrap()
            .contains("target has not finished registering")
    );
    assert!(worker.sent.is_empty(), "the script must not have started");
    let events = logs.0.lock().unwrap();
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(events[0].0, tracing::Level::WARN);
    for field in [
        "flow_id=flow",
        "event_name=github_pr_changed",
        "reason=\"target_flow_unsupported\"",
    ] {
        assert!(
            events[0].1.contains(field),
            "missing {field}: {:?}",
            events[0]
        );
    }
}

#[test]
fn no_flow_scope_warning_is_logged_once_across_retries_and_runs() {
    let f = Fixture::new(60);
    let mut run = f.run();
    run.deadline_at = Some(10_000);
    *f.source.readiness_refusal.lock().unwrap() = Some(basal_host::flow_refusal::FlowRefusal {
        reason: basal_host::flow_refusal::RefusalReason::NoFlowScope,
        provider: "plexus".into(),
        action: basal_host::catalog::EVENT_BODY_OP.into(),
        retry_after_ms: None,
        detail: None,
        message: None,
    });
    let manifest = Manifest::parse(&run.manifest).unwrap();
    let logs = CapturedLogs::default();
    for _ in 0..3 {
        assert!(matches!(
            f.rt.event_preamble(&run, &manifest).unwrap(),
            Preamble::Retry
        ));
        let retry_at =
            f.rt.saved_event_body(&run.run_id)
                .unwrap()
                .unwrap()
                .2
                .unwrap();
        f.rt.config.clock.set(retry_at);
    }
    f.rt.cancel(&run.run_id, "test").unwrap();
    assert_eq!(f.rt.admit_events(&[notice(1)]).unwrap().admitted, 1);
    let (second_id, _) = f.rt.startable().unwrap().pop().unwrap();
    let second = f.rt.run(&second_id).unwrap();
    assert_ne!(run.run_id, second.run_id);
    assert_eq!(run.flow_id, second.flow_id);
    assert!(matches!(
        f.rt.event_preamble(&second, &manifest).unwrap(),
        Preamble::Retry
    ));

    let events = logs.0.lock().unwrap();
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(events[0].0, tracing::Level::WARN);
    for field in [
        "flow_id=flow",
        "provider=plexus",
        "event_name=\"github_pr_changed\"",
        "reason=\"no_flow_scope\"",
    ] {
        assert!(
            events[0].1.contains(field),
            "missing {field}: {:?}",
            events[0]
        );
    }
    assert!(events[0].1.contains(&format!("run_id={}", run.run_id)));
}

#[test]
fn event_scope_warning_marker_is_cleared_when_run_is_cancelled() {
    let f = Fixture::new(60);
    let run = f.run();
    assert!(f.rt.mark_event_scope_warning(&run.run_id));
    assert!(!f.rt.mark_event_scope_warning(&run.run_id));

    f.rt.cancel(&run.run_id, "test").unwrap();

    assert!(f.rt.mark_event_scope_warning(&run.run_id));
}

#[test]
fn synthetic_event_dry_run_never_resolves_live() {
    let f = Fixture::new(60);
    let mut run = f.run();
    run.trigger = JsonText::new(json!({"event":{"module":"plexus","name":"github_pr_changed","version":1,"event_key":notice(0).event_key,"headers":{},"body":{"synthetic":true}}}).to_string()).unwrap();
    assert!(
        matches!(f.rt.event_preamble(&run,&Manifest::parse(&run.manifest).unwrap()).unwrap(),Preamble::Ready(trigger) if trigger == run.trigger)
    );
    assert!(f.source.calls.lock().unwrap().is_empty());
}

#[test]
fn same_key_on_different_subjects_is_not_a_duplicate() {
    let f = Fixture::new(60);
    f.catalog.set_event(
        "plexus",
        "github_issue_changed",
        1,
        basal_host::EventDecl {
            headers: vec![],
            origin: basal_host::EventOrigin::External,
            body: basal_host::EventBody::Resolved {
                resolve_op: basal_host::catalog::EVENT_BODY_OP.into(),
            },
        },
    );
    let mut request = f.request("flow");
    let mut manifest: serde_json::Value = serde_json::from_str(&request.manifest).unwrap();
    manifest["trigger"]["events"]
        .as_array_mut()
        .unwrap()
        .push(json!({"module":"plexus","name":"github_issue_changed","version":1}));
    request.manifest = manifest.to_string();
    let installed = f.rt.install(&request).unwrap();
    f.rt.approve("flow", 1, &installed.code_hash, "test")
        .unwrap();
    let mut other = notice(0);
    other.subject = "ck.account.event.plexus.github_issue_changed.v1".into();
    assert_eq!(f.rt.admit_events(&[notice(0), other]).unwrap().admitted, 2);
}

#[test]
fn malformed_notices_are_refused_before_admission() {
    let f = Fixture::new(60);
    f.approve("flow");
    for subject in [
        "ck.account.room.plexus.github_pr_changed.v1",
        "ck.account.event.plexus.github_pr_changed.v01",
        "ck.account.event.plexus.github_pr_changed.v0",
        "ck.account.event.plexus.github_pr_changed.v1.extra.more",
    ] {
        let mut invalid = notice(0);
        invalid.subject = subject.into();
        assert!(
            f.rt.admit_events(&[invalid]).is_err(),
            "invalid subject {subject}"
        );
    }
    let mut invalid = notice(0);
    invalid.event_key = "key with spaces".into();
    assert!(f.rt.admit_events(&[invalid]).is_err());
}

#[test]
fn body_returning_after_deadline_is_not_delivered_to_script() {
    let f = Fixture::new(60);
    let mut run = f.run();
    run.deadline_at = Some(2_000);
    let clock = f.rt.config.clock.clone();
    *f.source.on_call.lock().unwrap() = Some(Box::new(move || clock.set(2_000)));
    f.reply(reply(), Settlement::Fulfilled);
    assert!(
        matches!(f.rt.event_preamble(&run,&Manifest::parse(&run.manifest).unwrap()).unwrap(), Preamble::Failed {kind,..} if kind == "deadline")
    );
    assert!(
        f.rt.saved_event_body(&run.run_id)
            .unwrap()
            .is_none_or(|saved| saved.0.is_none())
    );
}

#[test]
fn first_approval_cutoff_is_per_flow_and_includes_equal_publish_time() {
    let f = Fixture::new(60);
    f.approve("old");
    f.rt.config.clock.set(2_000);
    f.approve("new");
    let mut between = notice(1);
    between.published_at_ms = 1_500;
    let report = f.rt.admit_events(&[between]).unwrap();
    assert_eq!(
        (
            report.admitted,
            report.matched,
            report.skipped_before_install
        ),
        (1, 1, 1)
    );
    let mut equal = notice(2);
    equal.published_at_ms = 2_000;
    assert_eq!(f.rt.admit_events(&[equal]).unwrap().admitted, 2);
    let health = f.rt.flow_health().unwrap();
    assert_eq!(
        health
            .iter()
            .find(|h| h.flow_id == "new")
            .unwrap()
            .skipped_before_install,
        1
    );
    assert_eq!(
        health
            .iter()
            .find(|h| h.flow_id == "old")
            .unwrap()
            .skipped_before_install,
        0
    );
}

#[test]
fn package_instance_first_approval_survives_version_changes() {
    let f = Fixture::new(60);
    f.catalog.add_agent("owner");
    let first = f.request("pkg");
    f.rt.register_approved_package_fixture(&first.script, &first.manifest)
        .unwrap();
    let instance = f.rt.ensure_instance("pkg", 1, "owner", 1).unwrap()["flow_id"]
        .as_str()
        .unwrap()
        .to_owned();
    f.rt.config.clock.set(3_000);
    let mut manifest: serde_json::Value = serde_json::from_str(&first.manifest).unwrap();
    manifest["version"] = json!(2);
    manifest["changes"] =
        json!("Changes the test behavior to exercise an upgrade while retaining its state.");
    f.rt.register_approved_package_fixture("return 2;", &manifest.to_string())
        .unwrap();
    f.rt.ensure_instance("pkg", 2, "owner", 2).unwrap();
    let first_approved: i64 =
        f.rt.store()
            .read(|c| {
                Ok(c.query_row(
                    "SELECT first_approved_at FROM flows WHERE flow_id=?1",
                    [&instance],
                    |r| r.get(0),
                )?)
            })
            .unwrap();
    assert_eq!(first_approved, 1_000);
    let mut between = notice(0);
    between.published_at_ms = 2_000;
    assert_eq!(f.rt.admit_events(&[between]).unwrap().admitted, 1);
}

#[test]
fn migration_22_backfills_first_approval_without_using_latest_version_time() {
    let c = crate::sqlite::open_in_memory().unwrap();
    c.execute_batch("PRAGMA foreign_keys=ON").unwrap();
    for m in crate::schema::MIGRATIONS.iter().filter(|m| m.version < 22) {
        c.execute_batch(m.statements).unwrap();
    }
    c.execute_batch(r#"
        INSERT INTO flows(flow_id,created_at,approved_version) VALUES ('normal',500,2),('pending',500,NULL);
        INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,installed_at,approved_at,approval_ref)
        VALUES ('normal',1,zeroblob(32),'{}','return 1;','operator','superseded',500,1000,'v1'),
               ('normal',2,zeroblob(32),'{}','return 2;','operator','approved',1500,2000,'v2');
        INSERT INTO flows(flow_id,created_at,approved_version,package) VALUES ('instance',1200,1,'pkg');
    "#).unwrap();
    c.execute_batch(
        crate::schema::MIGRATIONS
            .iter()
            .find(|m| m.version == 22)
            .unwrap()
            .statements,
    )
    .unwrap();
    let timestamp = |flow| {
        c.query_row(
            "SELECT first_approved_at FROM flows WHERE flow_id=?1",
            [flow],
            |r| r.get::<_, Option<i64>>(0),
        )
        .unwrap()
    };
    assert_eq!(timestamp("normal"), Some(1000));
    assert_eq!(timestamp("instance"), Some(1200));
    assert_eq!(timestamp("pending"), None);
}

#[test]
fn queued_history_before_approval_is_refused_without_a_run() {
    let f = Fixture::new(60);
    f.approve("flow");
    let mut old = notice(0);
    old.published_at_ms = 999;
    f.rt.store()
        .write(|tx| receipt(tx, "flow", &old, "backlog", 1000))
        .unwrap();
    assert_eq!(f.rt.drain_event_backlog().unwrap(), 0);
    let health = f.rt.flow_health().unwrap();
    assert_eq!(
        (health[0].event_backlog, health[0].skipped_before_install),
        (0, 1)
    );
    let runs: i64 =
        f.rt.store()
            .read(|c| Ok(c.query_row("SELECT COUNT(*) FROM live_runs", [], |r| r.get(0))?))
            .unwrap();
    assert_eq!(runs, 0);
}

#[test]
fn flow_targeted_notice_missing_header_is_refused_without_flows() {
    let f = Fixture::new(60);
    let mut notice = notice(0);
    notice.subject = "ck.account.event.prefrontal.digest_delivered.v1".into();
    let error = f.rt.admit_events(&[notice]).unwrap_err();
    assert!(error.to_string().contains("flow_id"), "{error}");
}

#[test]
fn stored_prefrontal_trigger_matches_only_the_new_subject() {
    let manifest = Manifest::parse_stored(&json!({"id":"flow","version":1,"purpose":"Receive events",
        "trigger":{"events":[{"module":"prefrontal-core","name":"digest_delivered","version":1,"max_age":"1m"}]}}).to_string()).unwrap();
    let mut n = notice(0);
    n.subject = "ck.account.event.prefrontal.digest_delivered.v1".into();
    assert!(n.target_flow().is_err());
    n.headers.insert("flow_id".into(), "flow".into());
    assert!(matches!(
        matches(&manifest, &n, "flow").unwrap(),
        HeaderMatch::Accepted
    ));
    assert!(matches!(
        matches(&manifest, &n, "other").unwrap(),
        HeaderMatch::Unrelated
    ));
    n.published_at_ms = 1000;
    assert!(stale(&manifest, &n, 62_000).unwrap());
    n.subject = "ck.account.event.prefrontal-core.digest_delivered.v1".into();
    assert!(matches!(
        matches(&manifest, &n, "flow").unwrap(),
        HeaderMatch::Unrelated
    ));
}

#[test]
fn journaled_flow_targeted_body_is_checked_against_run() {
    let f = Fixture::new(60);
    f.catalog.set_flow_capable("prefrontal", true);
    f.catalog.set_event(
        "prefrontal",
        "digest_delivered",
        1,
        basal_host::EventDecl {
            headers: vec![],
            origin: basal_host::EventOrigin::External,
            body: basal_host::EventBody::Resolved {
                resolve_op: basal_host::catalog::EVENT_BODY_OP.into(),
            },
        },
    );
    f.catalog.set_op(
        "prefrontal",
        basal_host::catalog::EVENT_BODY_OP,
        OpDecl {
            kind: Some(OpKind::Query),
            cause_echo: false,
            shell_capable: false,
        },
    );
    let request = InstallRequest {
        script: "return trigger.event.body.flow_id;".into(), author: "operator".into(), loop_override: false,
        manifest: json!({"id":"flow","version":1,"explanation":"Exercises the declared trigger and grants for a test, without additional effects.","purpose":"Replay delivered events",
            "trigger":{"events":[{"module":"prefrontal","name":"digest_delivered","version":1}]},
            "ops":[{"module":"prefrontal","op":basal_host::catalog::EVENT_BODY_OP}]}).to_string(),
    };
    let installed = f.rt.install(&request).unwrap();
    f.rt.approve("flow", 1, &installed.code_hash, "test")
        .unwrap();
    let mut notice = notice(0);
    notice.subject = "ck.account.event.prefrontal.digest_delivered.v1".into();
    notice.headers.insert("flow_id".into(), "flow".into());
    f.rt.admit_events(&[notice]).unwrap();
    let (id, _) = f.rt.startable().unwrap().remove(0);
    let run = f.rt.run(&id).unwrap();
    let manifest = Manifest::parse(&request.manifest).unwrap();
    for flow in ["other", "flow"] {
        let body = json!({"flow_id":flow}).to_string();
        f.rt.fixture_update_state(&id, |state| {
            state.event_bodies = vec![crate::run_records::Body::EventBody {
                digest: String::new(),
                body: Some(body),
                attempt: 1,
                retry_at: None,
                refusal: None,
            }];
        })
        .unwrap();
        match f.rt.event_preamble(&run, &manifest).unwrap() {
            Preamble::Failed { kind, .. } if flow == "other" => {
                assert_eq!(kind, "event_body_mismatch")
            }
            Preamble::Ready(_) if flow == "flow" => {}
            _ => panic!("unexpected preamble for {flow}"),
        }
    }
    assert!(
        f.source.calls.lock().unwrap().is_empty(),
        "saved bodies require no live fetch"
    );
}
