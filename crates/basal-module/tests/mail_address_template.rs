//! Run the shipped mail package through Basal's real worker and durable KV.
mod common;
#[path = "fixtures/mail-address/provider.rs"]
mod provider;

use std::{
    collections::VecDeque,
    path::{Path, PathBuf},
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
use provider::{ADDRESS, Interruption, MODULE, MailHost, OP, ScriptedReply, cursor};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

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

    fn script(&mut self, steps: Vec<(Value, Value)>) {
        self.host.inbox.lock().unwrap().scripted = Some(
            steps
                .into_iter()
                .map(|(arguments, reply)| ScriptedReply { arguments, reply })
                .collect::<VecDeque<_>>(),
        );
    }

    fn assert_script_done(&self) {
        let inbox = self.host.inbox.lock().unwrap();
        let left = inbox.scripted.as_ref().map_or(0, VecDeque::len);
        assert_eq!(left, 0, "scripted mail replies left unanswered");
    }

    /// The value durable KV holds under `mail`, or null before the first write.
    fn stored(&self) -> Value {
        use rusqlite::OptionalExtension;

        let text = self
            .module()
            .rt
            .store()
            .read(|conn| {
                Ok(conn
                    .query_row(
                        "SELECT value FROM kv WHERE flow_id=?1 AND key='mail'",
                        [&self.flow],
                        |row| row.get::<_, String>(0),
                    )
                    .optional()?)
            })
            .unwrap();
        text.map_or(Value::Null, |text| serde_json::from_str(&text).unwrap())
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

fn state(cursor: Value, pending: u32, sent: &[u64]) -> Value {
    json!({"cursor":cursor, "pending":pending, "sent":sent})
}

fn saved(cursor: Value, pending: u32, sent: &[u64]) -> Value {
    json!({"key":"mail", "value": state(cursor, pending, sent)})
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
fn address_off_keeps_the_cursor_and_pending_even_after_a_successful_page() {
    let mut t = Test::new();
    t.host.inbox.lock().unwrap().interrupt_after = Some((0, Interruption::Off));
    assert!(t.run(NOW).is_empty());
    assert_eq!(t.stored(), Value::Null);
    assert_eq!(t.calls(), [json!({})]);
    assert!(t.notices().is_empty());

    t.run(NOW + 5 * MIN);
    assert_eq!(t.stored(), state(cursor(1, 0), 0, &[]));
    let first = NOW + 10 * MIN;
    t.receive(1);
    assert_eq!(t.run(first), [saved(cursor(1, 1), 0, &[first])]);
    t.receive(2);
    assert_eq!(t.run(first + 5 * MIN), [saved(cursor(1, 3), 2, &[first])]);
    t.calls();
    assert_eq!(t.notices().len(), 1);

    t.receive(51);
    t.host.inbox.lock().unwrap().interrupt_after = Some((1, Interruption::Off));
    // Cooldown is over, yet neither the 50 from this run nor the 2 from before are mailed or lost.
    assert_eq!(
        t.run(first + 30 * MIN),
        [saved(cursor(1, 53), 52, &[first])]
    );
    assert_eq!(t.stored(), state(cursor(1, 53), 52, &[first]));
    assert_eq!(
        t.calls(),
        [
            json!({"cursor":cursor(1, 3)}),
            json!({"cursor":cursor(1, 53)})
        ]
    );
    assert_eq!(t.notices().len(), 1);

    // A new grant makes the kept cursor unknown, so the next check answers reset.
    t.host.inbox.lock().unwrap().grant = 2;
    assert_eq!(t.run(first + 35 * MIN), [saved(cursor(2, 54), 0, &[first])]);
    assert_eq!(t.stored(), state(cursor(2, 54), 0, &[first]));
    assert_eq!(t.calls(), [json!({"cursor":cursor(1, 53)})]);
    assert_eq!(t.notices().len(), 1);
}

#[test]
fn address_off_keeps_counted_pages_until_a_reset() {
    // Off after a page of 2 new mails: the next check without reset reports those 2 plus later ones.
    {
        let mut t = Test::new();
        t.script(vec![(
            json!({}),
            json!({"address":ADDRESS, "cursor":cursor(1, 10), "count":0, "more":false}),
        )]);
        assert_eq!(t.run(NOW), [saved(cursor(1, 10), 0, &[])]);
        assert_eq!(t.calls(), [json!({})]);
        t.assert_script_done();

        t.script(vec![
            (
                json!({"cursor":cursor(1, 10)}),
                json!({"address":ADDRESS, "cursor":cursor(1, 12), "count":2, "more":true}),
            ),
            (
                json!({"cursor":cursor(1, 12)}),
                json!({"outcome":"mail_address_off"}),
            ),
        ]);
        assert_eq!(t.run(NOW + 5 * MIN), [saved(cursor(1, 12), 2, &[])]);
        assert_eq!(t.stored(), state(cursor(1, 12), 2, &[]));
        assert_eq!(
            t.calls(),
            [
                json!({"cursor":cursor(1, 10)}),
                json!({"cursor":cursor(1, 12)})
            ]
        );
        assert!(t.notices().is_empty());
        t.assert_script_done();

        t.script(vec![(
            json!({"cursor":cursor(1, 12)}),
            json!({"address":ADDRESS, "cursor":cursor(1, 15), "count":3, "more":false}),
        )]);
        let next = NOW + 10 * MIN;
        assert_eq!(t.run(next), [saved(cursor(1, 15), 0, &[next])]);
        assert_eq!(t.stored(), state(cursor(1, 15), 0, &[next]));
        assert_eq!(t.calls(), [json!({"cursor":cursor(1, 12)})]);
        let notices = t.notices();
        assert_eq!(notices.len(), 1);
        billing_notice(&notices[0], "5 new emails to billing@example.com.", "them");
        t.assert_script_done();
    }

    // Off, then a reply with reset: only what came after the reset is reported.
    {
        let mut t = Test::new();
        t.script(vec![(
            json!({}),
            json!({"address":ADDRESS, "cursor":cursor(1, 20), "count":0, "more":false}),
        )]);
        assert_eq!(t.run(NOW), [saved(cursor(1, 20), 0, &[])]);
        t.calls();

        t.script(vec![
            (
                json!({"cursor":cursor(1, 20)}),
                json!({"address":ADDRESS, "cursor":cursor(1, 22), "count":2, "more":true}),
            ),
            (
                json!({"cursor":cursor(1, 22)}),
                json!({"outcome":"mail_address_off"}),
            ),
        ]);
        assert_eq!(t.run(NOW + 5 * MIN), [saved(cursor(1, 22), 2, &[])]);
        assert_eq!(t.stored(), state(cursor(1, 22), 2, &[]));
        assert_eq!(
            t.calls(),
            [
                json!({"cursor":cursor(1, 20)}),
                json!({"cursor":cursor(1, 22)})
            ]
        );
        assert!(t.notices().is_empty());

        let reset_at = NOW + 10 * MIN;
        t.script(vec![(
            json!({"cursor":cursor(1, 22)}),
            json!({
                "address":"orders@example.com",
                "cursor":cursor(2, 4),
                "count":1,
                "more":false,
                "reset":true
            }),
        )]);
        assert_eq!(t.run(reset_at), [saved(cursor(2, 4), 0, &[reset_at])]);
        assert_eq!(t.stored(), state(cursor(2, 4), 0, &[reset_at]));
        assert_eq!(t.calls(), [json!({"cursor":cursor(1, 22)})]);
        let notices = t.notices();
        assert_eq!(notices.len(), 1);
        notice(
            &notices[0],
            "New mail for orders@example.com",
            "1 new email to orders@example.com.",
            "it",
        );
        t.assert_script_done();
    }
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

const RECORDED_JSON_FILES: [&str; 17] = [
    "catalog-row.json",
    "check.first.reply.json",
    "check.first.request.json",
    "check.mail-address-off.reply.json",
    "check.mail-address-off.request.json",
    "check.mail-unavailable.reply.json",
    "check.mail-unavailable.request.json",
    "check.more.reply.json",
    "check.more.request.json",
    "check.nothing-new.reply.json",
    "check.nothing-new.request.json",
    "check.reset.reply.json",
    "check.reset.request.json",
    "check.rest.reply.json",
    "check.rest.request.json",
    "check.two-new.reply.json",
    "check.two-new.request.json",
];

fn vector_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/mail-address-v1")
}

fn vector_json(file: &str) -> Value {
    serde_json::from_slice(&std::fs::read(vector_dir().join(file)).unwrap()).unwrap()
}

/// Recorded request `arguments` and reply body. The recording's route, like an
/// automation's route, does not declare `tool-result/v1`, so each reply file
/// already holds the bare object the script receives.
fn recorded(name: &str) -> (Value, Value) {
    let request = vector_json(&format!("check.{name}.request.json"));
    assert_eq!(request["name"], json!(OP));
    assert_eq!(request.as_object().unwrap().len(), 2);
    let bare = vector_json(&format!("check.{name}.reply.json"));
    assert!(bare.is_object(), "check.{name} reply is not an object");
    assert!(
        bare.get("structuredContent").is_none() && bare.get("content").is_none(),
        "check.{name} is still a tool-result/v1 envelope"
    );
    if let Some(outcome) = bare.get("outcome") {
        assert!(matches!(
            outcome.as_str(),
            Some("mail_unavailable" | "mail_address_off")
        ));
    }
    (request["arguments"].clone(), bare)
}

#[test]
fn mail_address_recorded_vectors_are_pinned() {
    let dir = vector_dir();
    let mut expected_files: Vec<String> = RECORDED_JSON_FILES
        .iter()
        .map(|name| (*name).to_owned())
        .chain(["README.md".to_owned(), "SHA256SUMS".to_owned()])
        .collect();
    expected_files.sort();
    let mut actual_files: Vec<String> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    actual_files.sort();
    assert_eq!(actual_files, expected_files);

    let sums = std::fs::read_to_string(dir.join("SHA256SUMS")).unwrap();
    assert_eq!(
        format!("{:x}", Sha256::digest(sums.as_bytes())),
        "c5a6d68b92d85c5ac4645043a24c4a2d4f7cc54f735cfd1305714e6f1f1e018c"
    );
    let entries: Vec<(&str, &str)> = sums
        .lines()
        .map(|line| line.split_once("  ").unwrap())
        .collect();
    assert_eq!(
        entries.iter().map(|(_, file)| *file).collect::<Vec<_>>(),
        RECORDED_JSON_FILES
    );
    for (hash, file) in entries {
        assert_eq!(
            format!(
                "{:x}",
                Sha256::digest(std::fs::read(dir.join(file)).unwrap())
            ),
            hash,
            "{file}"
        );
    }

    let readme = std::fs::read_to_string(dir.join("README.md")).unwrap();
    assert!(!readme.contains("/Users/"));
    assert!(readme.contains("065430485a07958d672048733d9fddc7219f5750766bcbeab6bb53d1d472e8ec"));

    let catalog = vector_json("catalog-row.json");
    assert_eq!(catalog["name"], json!(OP));
    assert_eq!(catalog["result_format"], json!("tool-result/v1"));
    assert_eq!(
        catalog["input_schema"],
        json!({
            "additionalProperties":false,
            "properties":{"cursor":{"maxLength":16384,"type":"string"}},
            "type":"object"
        })
    );
}

#[test]
fn recorded_checks_play_through_the_real_script() {
    let mut t = Test::new();

    // Run 1: first baselines at C1 with nothing counted.
    let (first_args, first_reply) = recorded("first");
    assert_eq!(first_args, json!({}));
    let c1 = first_reply["cursor"].clone();
    assert_eq!(c1.as_str().unwrap().len(), 71);
    t.script(vec![(first_args.clone(), first_reply)]);
    assert_eq!(t.run(NOW), [saved(c1.clone(), 0, &[])]);
    assert_eq!(t.stored(), state(c1.clone(), 0, &[]));
    assert_eq!(t.calls(), [first_args]);
    assert!(t.notices().is_empty());
    t.assert_script_done();

    // Run 2: nothing-new leaves cursor and count unchanged, so nothing is written.
    let (quiet_args, quiet_reply) = recorded("nothing-new");
    assert_eq!(quiet_args, json!({"cursor":c1}));
    t.script(vec![(quiet_args.clone(), quiet_reply)]);
    assert!(t.run(NOW + 5 * MIN).is_empty());
    assert_eq!(t.stored(), state(c1.clone(), 0, &[]));
    assert_eq!(t.calls(), [quiet_args]);
    assert!(t.notices().is_empty());
    t.assert_script_done();

    // Run 3: two-new wakes with one notice for 2 emails to invoices@example.com.
    let (two_args, two_reply) = recorded("two-new");
    assert_eq!(two_args, json!({"cursor":c1}));
    let c2 = two_reply["cursor"].clone();
    assert_eq!(c2.as_str().unwrap().len(), 103);
    let sent_at = NOW + 10 * MIN;
    t.script(vec![(two_args.clone(), two_reply)]);
    assert_eq!(t.run(sent_at), [saved(c2.clone(), 0, &[sent_at])]);
    assert_eq!(t.stored(), state(c2.clone(), 0, &[sent_at]));
    assert_eq!(t.calls(), [two_args]);
    let notices = t.notices();
    assert_eq!(notices.len(), 1);
    notice(
        &notices[0],
        "New mail for invoices@example.com",
        "2 new emails to invoices@example.com.",
        "them",
    );
    t.assert_script_done();

    // Run 4: more and rest belong to one run because more is true and rest takes its cursor.
    let (more_args, more_reply) = recorded("more");
    let (rest_args, rest_reply) = recorded("rest");
    let c3 = more_reply["cursor"].clone();
    let c4 = rest_reply["cursor"].clone();
    assert_eq!(more_args, json!({"cursor":c2}));
    assert_eq!(more_reply["more"], json!(true));
    assert_eq!(more_reply["count"], json!(50));
    assert_eq!(c3.as_str().unwrap().len(), 978);
    assert_eq!(rest_args, json!({"cursor":c3}));
    assert_eq!(rest_reply["more"], json!(false));
    assert_eq!(c4.as_str().unwrap().len(), 919);
    t.script(vec![
        (more_args.clone(), more_reply),
        (rest_args.clone(), rest_reply),
    ]);
    // Five minutes after the notice, cooldown holds the 51 counted emails without a notice.
    assert_eq!(t.run(NOW + 15 * MIN), [saved(c4.clone(), 51, &[sent_at])]);
    assert_eq!(t.stored(), state(c4.clone(), 51, &[sent_at]));
    assert_eq!(t.calls(), [more_args, rest_args]);
    assert_eq!(t.notices().len(), 1);
    t.assert_script_done();

    // Run 5: reset drops the 51 kept from invoices@example.com and moves to C5.
    let (reset_args, reset_reply) = recorded("reset");
    assert_eq!(reset_args, json!({"cursor":c4}));
    assert_eq!(reset_reply["reset"], json!(true));
    let c5 = reset_reply["cursor"].clone();
    assert_eq!(c5.as_str().unwrap().len(), 71);
    t.script(vec![(reset_args.clone(), reset_reply)]);
    assert_eq!(t.run(NOW + 20 * MIN), [saved(c5.clone(), 0, &[sent_at])]);
    assert_eq!(t.stored(), state(c5.clone(), 0, &[sent_at]));
    assert_eq!(t.calls(), [reset_args]);
    assert_eq!(t.notices().len(), 1);
    t.assert_script_done();

    // Both recorded expected-outcome replies ask with C5, the cursor reset left in KV.
    let (unavailable_args, unavailable_reply) = recorded("mail-unavailable");
    assert_eq!(unavailable_args, json!({"cursor":c5}));
    t.script(vec![(unavailable_args.clone(), unavailable_reply)]);
    assert!(t.run(NOW + 25 * MIN).is_empty());
    assert_eq!(t.stored(), state(c5.clone(), 0, &[sent_at]));
    assert_eq!(t.calls(), [unavailable_args]);
    assert_eq!(t.notices().len(), 1);
    t.assert_script_done();

    let (off_args, off_reply) = recorded("mail-address-off");
    assert_eq!(off_args, json!({"cursor":c5}));
    t.script(vec![(off_args.clone(), off_reply)]);
    assert!(t.run(NOW + 30 * MIN).is_empty());
    assert_eq!(t.stored(), state(c5, 0, &[sent_at]));
    assert_eq!(t.calls(), [off_args]);
    assert_eq!(t.notices().len(), 1);
    t.assert_script_done();
}

#[test]
fn recorded_replies_meet_script_rules_and_max_cursor_saves() {
    // Non-outcome replies must satisfy the script's validation (count 0..=50,
    // non-empty string cursor, boolean `more`); outcome replies branch on `outcome`
    // before validation. All eight also ran to RunState::Succeeded through the
    // real script in recorded_checks_play_through_the_real_script.
    for (name, outcome) in [
        ("first", None),
        ("nothing-new", None),
        ("two-new", None),
        ("more", None),
        ("rest", None),
        ("reset", None),
        ("mail-unavailable", Some("mail_unavailable")),
        ("mail-address-off", Some("mail_address_off")),
    ] {
        let (_, bare) = recorded(name);
        if let Some(outcome) = outcome {
            assert_eq!(bare["outcome"], json!(outcome));
            continue;
        }
        let cursor_text = bare["cursor"].as_str().unwrap_or("");
        assert!(!cursor_text.is_empty(), "{name} has an empty cursor");
        assert!(
            bare["count"].as_u64().is_some_and(|count| count <= 50),
            "{name} count outside 0..=50"
        );
        assert!(bare["more"].is_boolean(), "{name} more is not boolean");
    }

    // A cursor of the largest size `input_schema` allows is accepted by the script
    // and saved in durable KV, then read back into the next request.
    let max_cursor =
        vector_json("catalog-row.json")["input_schema"]["properties"]["cursor"]["maxLength"]
            .as_u64()
            .unwrap();
    assert_eq!(max_cursor, 16_384);
    let big = "c".repeat(16_384);
    assert_eq!(big.len() as u64, max_cursor);

    let mut t = Test::new();
    t.script(vec![(
        json!({}),
        json!({"address":"orders@example.com", "cursor":big, "count":0, "more":false}),
    )]);
    assert_eq!(t.run(NOW), [saved(json!(big), 0, &[])]);
    assert_eq!(t.stored(), state(json!(big), 0, &[]));
    assert_eq!(t.calls(), [json!({})]);
    assert!(t.notices().is_empty());
    t.assert_script_done();

    let next_at = NOW + 5 * MIN;
    t.script(vec![(
        json!({"cursor":big}),
        json!({"address":"orders@example.com", "cursor":"next", "count":2, "more":false}),
    )]);
    assert_eq!(t.run(next_at), [saved(json!("next"), 0, &[next_at])]);
    assert_eq!(t.calls(), [json!({"cursor":big})]);
    assert_eq!(t.stored(), state(json!("next"), 0, &[next_at]));
    let notices = t.notices();
    assert_eq!(notices.len(), 1);
    notice(
        &notices[0],
        "New mail for orders@example.com",
        "2 new emails to orders@example.com.",
        "them",
    );
    t.assert_script_done();
}
