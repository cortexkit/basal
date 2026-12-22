//! Run the shipped mail package through Basal's real worker and durable KV.
mod common;
#[path = "fixtures/mail-address/provider.rs"]
mod provider;

use std::{
    path::PathBuf,
    sync::{Arc, atomic::Ordering},
};

use basal_core::{Boundary, Clock, Config, Durability, Hooks, Manifest, NoHooks, RunState, Step};
use basal_host::{MockCatalog, MockConsent, OpDecl, OpKind};
use basal_module::{
    caller::Caller,
    dryrun::DryRunConfig,
    module::{Hosts, Module, ModuleConfig},
    pool::ProcessSpawner,
    unconfigured::NoWaitingTransport,
};
use basal_proto::{CallKind, JsonText, Primitive};
use basal_testkit::harness::FnHooks;
use provider::{ADDRESS, Interruption, MODULE, MailHost, OP, cursor};
use serde_json::{Value, json};

const SCRIPT: &str = include_str!("../../../templates/mail-address/flow.js");
const MANIFEST: &str = include_str!("../../../templates/mail-address/manifest.json");
const OWNER: &str = "ag_test";
const NOW: u64 = 1_700_000_000_000;
const MIN: u64 = 60_000;
const DAY: u64 = 24 * 60 * MIN;

struct Test {
    dir: PathBuf,
    host: Arc<MailHost>,
    config: ModuleConfig,
    module: Option<Module>,
    flow: String,
    runs: usize,
}

impl Test {
    fn new() -> Self {
        Self::with_hooks(Arc::new(MailHost::default()), Arc::new(NoHooks))
    }

    fn with_hooks(host: Arc<MailHost>, hooks: Arc<dyn Hooks>) -> Self {
        let dir = common::scratch("mail-address");
        let config = ModuleConfig {
            store_path: dir.join("basal.db"),
            durability: Durability::throwaway(),
            runtime: Config {
                clock: Clock::manual(common::T0),
                install_gate: basal_core::InstallGate::Off,
                ..Config::default()
            },
            pool: common::pool_config(&common::Options::with_worker()),
            engine: Default::default(),
            dry_run: DryRunConfig {
                max_fires: 0,
                ..DryRunConfig::new(dir.join("dry-run"))
            },
        };
        let mut test = Self {
            dir,
            host,
            config,
            module: None,
            flow: basal_core::packages::instance_id("mail-address", OWNER),
            runs: 0,
        };
        test.start(hooks);
        let module = test.module();
        let registered = module
            .handle(
                &Caller::Core,
                "package.register",
                json!({
                    "script":SCRIPT,"manifest":MANIFEST
                }),
            )
            .unwrap();
        assert_eq!(registered["package"], "mail-address");
        assert_eq!(registered["version"], 1);
        module
            .rt
            .approve_package_fixture("mail-address", 1)
            .unwrap();
        let ensured = module
            .handle(
                &Caller::Core,
                "flow.instance.ensure",
                json!({
                    "package":"mail-address","version":1,"agent_id":OWNER,"generation":1
                }),
            )
            .unwrap();
        assert_eq!(ensured["flow_id"], test.flow);
        assert!(module.rt.cards(&test.flow).unwrap().is_empty());
        test
    }

    fn start(&mut self, hooks: Arc<dyn Hooks>) {
        let catalog = MockCatalog::standard();
        catalog.add_named_agent(OWNER, "Test Fonso");
        catalog.set_flow_capable(MODULE, true);
        catalog.set_op(
            MODULE,
            OP,
            OpDecl {
                kind: Some(OpKind::Query),
                cause_echo: false,
                shell_capable: false,
            },
        );
        let module = Module::start(
            self.config.clone(),
            Hosts {
                host: self.host.clone(),
                catalog: Arc::new(catalog),
                consent: Arc::new(MockConsent::new()),
                transport: Arc::new(NoWaitingTransport),
                hooks,
            },
            Arc::new(ProcessSpawner::new(&self.config.pool)),
        )
        .unwrap();
        module.rt.retain_detail_for_test().unwrap();
        self.module = Some(module);
    }

    fn module(&self) -> &Module {
        self.module.as_ref().unwrap()
    }

    fn admit(&mut self, now: u64) -> String {
        self.host.clock.store(now, Ordering::Relaxed);
        self.runs += 1;
        self.module()
            .rt
            .admit_trigger(&self.flow, &format!("run-{}", self.runs), JsonText::null())
            .unwrap()
            .run_id()
            .unwrap()
            .to_owned()
    }

    fn finish(&self, run: &str, state: RunState) -> Vec<Value> {
        self.module().engine.run_until_idle(100).unwrap();
        let done = self.module().rt.run(run).unwrap();
        assert_eq!(done.state, state, "{done:#?}");
        self.module()
            .rt
            .calls(run)
            .unwrap()
            .iter()
            .filter(|row| row.kind == CallKind::Primitive(Primitive::KvSet))
            .map(|row| serde_json::from_str(row.args.as_str()).unwrap())
            .collect()
    }

    fn run(&mut self, now: u64) -> Vec<Value> {
        let run = self.admit(now);
        self.finish(&run, RunState::Succeeded)
    }

    fn calls(&self) -> Vec<Value> {
        std::mem::take(&mut self.host.inbox.lock().unwrap().calls)
    }

    fn receive(&self, count: u32) {
        self.host.inbox.lock().unwrap().total += count;
    }

    fn notices(&self) -> Vec<Value> {
        self.host
            .mock
            .effects()
            .iter()
            .map(|effect| {
                assert_eq!(effect.op, "sink.digest");
                let args: Value = serde_json::from_str(&effect.args).unwrap();
                assert_eq!(args["agent"], OWNER);
                assert_eq!(args["action"], "wake");
                assert!(args.get("replace_key").is_none());
                assert!(args["options"].get("replace_key").is_none());
                args["item"].clone()
            })
            .collect()
    }
}

impl Drop for Test {
    fn drop(&mut self) {
        drop(self.module.take());
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn saved(cursor: Value, pending: u32, sent: &[u64]) -> Value {
    json!({"key":"mail", "value": {"cursor":cursor, "pending":pending, "sent":sent}})
}

fn notice(item: &Value, title: &str, sentence: &str, pronoun: &str) {
    assert_eq!(item["title"], title);
    assert_eq!(
        item["body"],
        format!(
            "{sentence} Read {pronoun} from a program with `tools.mail_address.messages_list`."
        )
    );
}

fn billing_notice(item: &Value, sentence: &str, pronoun: &str) {
    notice(item, "New mail for billing@example.com", sentence, pronoun);
}

#[test]
fn manifest_stays_inside_the_persona_bound() {
    use basal_core::persona::{OpObservation, persona_bound};

    let m = Manifest::parse(MANIFEST).unwrap();
    persona_bound(
        &m,
        &[(
            (MODULE.into(), OP.into()),
            OpObservation::Resolved {
                kind: OpKind::Query,
                model_tool: false,
            },
        )]
        .into_iter()
        .collect(),
    )
    .unwrap();
    let source: Value = serde_json::from_str(MANIFEST).unwrap();
    assert_eq!(
        source["trigger"],
        json!({"schedule":{"interval":"5m","missed":"skip"}})
    );
    assert_eq!(source["ops"], json!([{"module":MODULE,"op":OP}]));
    assert_eq!(
        source["sinks"],
        json!([{"agent":"$self","digest_max":"wake"}])
    );
    for key in [
        "params",
        "template",
        "audience",
        "facts",
        "board",
        "board_read",
        "model_cost_usd",
    ] {
        assert!(source.get(key).is_none(), "unexpected {key}");
    }
}

#[test]
fn baselines_old_mail_and_wakes_once_for_exactly_two_new_emails() {
    let mut t = Test::new();
    t.receive(12);
    assert_eq!(t.run(NOW), [saved(cursor(1, 12), 0, &[])]);
    assert_eq!(t.calls(), [json!({})]);
    assert!(t.notices().is_empty());

    let at = NOW + 5 * MIN;
    t.receive(2);
    assert_eq!(t.run(at), [saved(cursor(1, 14), 0, &[at])]);
    assert_eq!(t.calls(), [json!({"cursor":cursor(1, 12)})]);
    let notices = t.notices();
    assert_eq!(notices.len(), 1);
    billing_notice(&notices[0], "2 new emails to billing@example.com.", "them");

    // Let even the previous notice's daily limit expire without writing KV.
    assert!(t.run(at + DAY).is_empty());
    assert_eq!(t.calls(), [json!({"cursor":cursor(1, 14)})]);
    assert_eq!(t.notices().len(), 1);
}

#[test]
fn pages_until_done_or_five_calls_and_keeps_the_rest_for_next_run() {
    for (count, reported, sentence, sent_pages) in [
        (109, 109, "109 new emails to billing@example.com.", 3),
        (
            252,
            250,
            "At least 250 new emails to billing@example.com.",
            5,
        ),
    ] {
        let mut t = Test::new();
        t.run(NOW);
        t.calls();
        t.receive(count);
        let at = NOW + 5 * MIN;
        assert_eq!(t.run(at), [saved(cursor(1, reported), 0, &[at])]);
        let calls: Vec<_> = (0..sent_pages)
            .map(|p| json!({"cursor":cursor(1, 50 * p)}))
            .collect();
        assert_eq!(t.calls(), calls);
        let notices = t.notices();
        assert_eq!(notices.len(), 1);
        billing_notice(&notices[0], sentence, "them");

        if reported < count {
            let later = at + 30 * MIN;
            assert_eq!(t.run(later), [saved(cursor(1, count), 0, &[at, later])]);
            assert_eq!(t.calls(), [json!({"cursor":cursor(1, reported)})]);
            let notices = t.notices();
            assert_eq!(notices.len(), 2);
            billing_notice(&notices[1], "2 new emails to billing@example.com.", "them");
        }
    }
}

#[test]
fn cooldown_carries_mail_into_the_next_notice() {
    let mut t = Test::new();
    t.run(NOW);
    let first = NOW + 5 * MIN;
    t.receive(1);
    t.run(first);
    billing_notice(&t.notices()[0], "1 new email to billing@example.com.", "it");

    t.receive(1);
    assert_eq!(t.run(first + 5 * MIN), [saved(cursor(1, 2), 1, &[first])]);
    assert!(t.run(first + 30 * MIN - 1).is_empty());
    assert_eq!(t.notices().len(), 1);

    t.receive(1);
    let next = first + 30 * MIN;
    assert_eq!(t.run(next), [saved(cursor(1, 3), 0, &[first, next])]);
    let notices = t.notices();
    assert_eq!(notices.len(), 2);
    billing_notice(&notices[1], "2 new emails to billing@example.com.", "them");
}

#[test]
fn twenty_first_notice_waits_a_full_rolling_day() {
    let mut t = Test::new();
    t.run(NOW);
    let first = NOW + 5 * MIN;
    let mut sent = Vec::new();
    for n in 0..20 {
        let at = first + u64::from(n) * 30 * MIN;
        t.receive(1);
        sent.push(at);
        assert_eq!(t.run(at), [saved(cursor(1, n + 1), 0, &sent)]);
    }
    t.receive(2);
    assert_eq!(
        t.run(first + 20 * 30 * MIN),
        [saved(cursor(1, 22), 2, &sent)]
    );
    t.receive(1);
    assert_eq!(t.run(first + DAY - 1), [saved(cursor(1, 23), 3, &sent)]);
    assert_eq!(t.notices().len(), 20);

    sent.remove(0);
    sent.push(first + DAY);
    assert_eq!(t.run(first + DAY), [saved(cursor(1, 23), 0, &sent)]);
    let notices = t.notices();
    assert_eq!(notices.len(), 21);
    billing_notice(&notices[20], "3 new emails to billing@example.com.", "them");
}

#[test]
fn reset_drops_the_old_address_count_but_keeps_the_cooldown() {
    let mut t = Test::new();
    t.run(NOW);
    let first = NOW + 5 * MIN;
    t.receive(1);
    t.run(first);
    t.receive(2);
    assert_eq!(t.run(first + 5 * MIN), [saved(cursor(1, 3), 2, &[first])]);

    {
        let mut inbox = t.host.inbox.lock().unwrap();
        inbox.grant = 2;
        inbox.total = 15;
        inbox.address = json!("orders@example.com");
    }
    assert_eq!(t.run(first + 10 * MIN), [saved(cursor(2, 15), 0, &[first])]);
    t.receive(1);
    assert_eq!(t.run(first + 15 * MIN), [saved(cursor(2, 16), 1, &[first])]);
    assert_eq!(t.notices().len(), 1);

    let next = first + 30 * MIN;
    assert_eq!(t.run(next), [saved(cursor(2, 16), 0, &[first, next])]);
    let notices = t.notices();
    assert_eq!(notices.len(), 2);
    notice(
        &notices[1],
        "New mail for orders@example.com",
        "1 new email to orders@example.com.",
        "it",
    );
}

#[test]
fn unavailable_stops_paging_without_losing_an_earlier_page() {
    let mut t = Test::new();
    t.host.inbox.lock().unwrap().interrupt_after = Some((0, Interruption::Unavailable));
    assert!(t.run(NOW).is_empty());
    assert_eq!(t.calls(), [json!({})]);
    assert!(t.notices().is_empty());

    t.run(NOW + 5 * MIN);
    let first = NOW + 10 * MIN;
    t.receive(1);
    t.run(first);
    t.calls();

    t.receive(52);
    t.host.inbox.lock().unwrap().interrupt_after = Some((1, Interruption::Unavailable));
    assert_eq!(t.run(first + 5 * MIN), [saved(cursor(1, 51), 50, &[first])]);
    assert_eq!(
        t.calls(),
        [
            json!({"cursor":cursor(1, 1)}),
            json!({"cursor":cursor(1, 51)})
        ]
    );

    // Even when the cooldown is over, a run with no address cannot send the pending count.
    t.host.inbox.lock().unwrap().interrupt_after = Some((0, Interruption::Unavailable));
    assert!(t.run(first + 30 * MIN).is_empty());
    assert_eq!(t.notices().len(), 1);

    // A successful page can supply the address even if the following page is unavailable.
    t.receive(49);
    t.host.inbox.lock().unwrap().interrupt_after = Some((1, Interruption::Unavailable));
    let next = first + 35 * MIN;
    assert_eq!(t.run(next), [saved(cursor(1, 101), 0, &[first, next])]);
    let notices = t.notices();
    assert_eq!(notices.len(), 2);
    billing_notice(
        &notices[1],
        "At least 100 new emails to billing@example.com.",
        "them",
    );
}

#[test]
fn address_off_clears_the_cursor_and_pending_even_after_a_successful_page() {
    let mut t = Test::new();
    t.host.inbox.lock().unwrap().interrupt_after = Some((0, Interruption::Off));
    assert!(t.run(NOW).is_empty());
    assert_eq!(t.calls(), [json!({})]);
    assert!(t.notices().is_empty());

    t.run(NOW + 5 * MIN);
    let first = NOW + 10 * MIN;
    t.receive(1);
    t.run(first);
    t.receive(2);
    assert_eq!(t.run(first + 5 * MIN), [saved(cursor(1, 3), 2, &[first])]);
    t.calls();

    t.receive(51);
    t.host.inbox.lock().unwrap().interrupt_after = Some((1, Interruption::Off));
    assert_eq!(t.run(first + 30 * MIN), [saved(Value::Null, 0, &[first])]);
    assert_eq!(
        t.calls(),
        [
            json!({"cursor":cursor(1, 3)}),
            json!({"cursor":cursor(1, 53)})
        ]
    );
    assert_eq!(t.notices().len(), 1);

    t.host.inbox.lock().unwrap().grant = 2;
    assert_eq!(t.run(first + 35 * MIN), [saved(cursor(2, 54), 0, &[first])]);
    assert_eq!(t.calls(), [json!({})]);
    assert_eq!(t.notices().len(), 1);
}

#[test]
fn unknown_error_fails_visibly_without_consuming_the_cursor() {
    let mut t = Test::new();
    t.run(NOW);
    t.receive(51);
    for interruption in [Interruption::UnexpectedOutcome, Interruption::Rejected] {
        t.host.inbox.lock().unwrap().interrupt_after = Some((1, interruption));
        let run = t.admit(NOW + 5 * MIN);
        assert!(t.finish(&run, RunState::Failed).is_empty());
        assert!(t.module().rt.run(&run).unwrap().error_kind.is_some());
        assert!(t.notices().is_empty());
    }
    let later = NOW + 10 * MIN;
    assert_eq!(t.run(later), [saved(cursor(1, 51), 0, &[later])]);
    let notices = t.notices();
    assert_eq!(notices.len(), 1);
    billing_notice(&notices[0], "51 new emails to billing@example.com.", "them");
}

#[test]
fn an_unfinished_look_without_new_mail_goes_on_quietly() {
    let mut t = Test::new();
    t.receive(3);
    t.host.inbox.lock().unwrap().empty_pages = 7;
    // Five calls per run: the first look needs a second run to finish.
    assert_eq!(t.run(NOW), [saved(json!("grant1/3+3"), 0, &[])]);
    assert_eq!(t.calls().len(), 5);
    assert_eq!(t.run(NOW + 5 * MIN), [saved(cursor(1, 3), 0, &[])]);
    assert_eq!(
        t.calls(),
        [
            json!({"cursor":"grant1/3+3"}),
            json!({"cursor":"grant1/3+2"}),
            json!({"cursor":"grant1/3+1"})
        ]
    );
    assert!(t.notices().is_empty());

    t.receive(7);
    t.host.inbox.lock().unwrap().empty_pages = 9;
    let at = NOW + 10 * MIN;
    t.run(at);
    let notices = t.notices();
    assert_eq!(notices.len(), 1);
    billing_notice(
        &notices[0],
        "At least 7 new emails to billing@example.com.",
        "them",
    );
}

#[test]
fn an_answer_the_provider_dropped_is_asked_again_with_the_same_cursor() {
    let mut t = Test::new();
    t.run(NOW);
    t.calls();
    t.receive(51);
    t.host.inbox.lock().unwrap().interrupt_after = Some((1, Interruption::NotRetained));
    let at = NOW + 5 * MIN;
    assert_eq!(t.run(at), [saved(cursor(1, 51), 0, &[at])]);
    assert_eq!(
        t.calls(),
        [
            json!({"cursor":cursor(1, 0)}),
            json!({"cursor":cursor(1, 50)}),
            json!({"cursor":cursor(1, 50)})
        ]
    );
    billing_notice(
        &t.notices()[0],
        "51 new emails to billing@example.com.",
        "them",
    );
}

#[test]
fn bad_address_text_does_not_send_or_drop_pending_mail() {
    let mut t = Test::new();
    t.run(NOW);
    for (count, bad_address) in [
        json!({"name":ADDRESS}),
        json!("mail\r\n@example.com"),
        json!("mail\u{85}@example.com"),
        json!("x".repeat(255)),
    ]
    .into_iter()
    .enumerate()
    {
        t.host.inbox.lock().unwrap().address = bad_address;
        t.receive(1);
        let pending = u32::try_from(count + 1).unwrap();
        assert_eq!(
            t.run(NOW + u64::from(pending) * 5 * MIN),
            [saved(cursor(1, pending), pending, &[])]
        );
        assert!(t.notices().is_empty());
    }
    let address = format!(
        "{}@{}.{}.{}.example.com",
        "a".repeat(59),
        "b".repeat(60),
        "c".repeat(60),
        "d".repeat(60)
    );
    assert_eq!(address.len(), 254);
    t.host.inbox.lock().unwrap().address = json!(address);
    let later = NOW + 25 * MIN;
    assert_eq!(t.run(later), [saved(cursor(1, 4), 0, &[later])]);
    let notices = t.notices();
    assert_eq!(notices.len(), 1);
    notice(
        &notices[0],
        &format!("New mail for {}…", &address[..186]),
        &format!("4 new emails to {address}."),
        "them",
    );
}

#[test]
fn crash_after_delivery_before_save_loses_no_mail() {
    let host = Arc::new(MailHost::default());
    let effects = host.mock.clone();
    let hooks = FnHooks(move |_: &str, boundary: &Boundary| {
        if matches!(boundary, Boundary::DriverDispatched { .. }) && !effects.effects().is_empty() {
            Step::Crash
        } else {
            Step::Continue
        }
    });
    let mut t = Test::with_hooks(host, Arc::new(hooks));
    t.run(NOW);
    t.receive(2);
    let first = NOW + 5 * MIN;
    let run = t.admit(first);
    // The host applied the notice, but Basal hasn't recorded the reply or let the script save.
    assert!(t.module().engine.run_until_idle(100).is_err());
    let applied = t.notices();
    assert_eq!(applied.len(), 1);
    billing_notice(&applied[0], "2 new emails to billing@example.com.", "them");

    drop(t.module.take());
    t.start(Arc::new(NoHooks));
    assert_eq!(
        t.finish(&run, RunState::Succeeded),
        [saved(cursor(1, 2), 0, &[first])]
    );
    let calls = t.module().rt.calls(&run).unwrap();
    let position = |primitive| {
        calls
            .iter()
            .find(|row| row.kind == CallKind::Primitive(primitive))
            .unwrap()
            .position
    };
    assert!(position(Primitive::SinkDigest) < position(Primitive::KvSet));
    let after_recovery = t.notices();
    assert!((1..=2).contains(&after_recovery.len()));
    assert!(after_recovery.iter().all(|item| *item == applied[0]));

    t.receive(1);
    let later = first + 30 * MIN;
    assert_eq!(t.run(later), [saved(cursor(1, 3), 0, &[first, later])]);
    let notices = t.notices();
    assert_eq!(notices.len(), after_recovery.len() + 1);
    billing_notice(
        notices.last().unwrap(),
        "1 new email to billing@example.com.",
        "it",
    );
}
