use std::path::Path;
use std::sync::mpsc::{self, Receiver, Sender};
use std::time::Duration;

use basal_core::{Clock, Config, Durability, InstallGate};
use basal_module::dryrun::DryRunConfig;
use basal_module::module::{Module, ModuleConfig};
use basal_module::ops::OpError;
use basal_module::pool::ProcessSpawner;

use super::*;

fn switch(module: &Module, package: &str, on: bool) -> Value {
    module
        .handle(
            &Caller::Operator,
            "flow.persona.switch",
            json!({"package":package,"persona_id":person()["id"],"on":on}),
        )
        .unwrap()
}

fn register(module: &Module, manifest: &Value) -> Result<Value, OpError> {
    module.handle(
        &Caller::Core,
        "package.register",
        register_args(SCRIPT, manifest, person()),
    )
}

fn growth(base: &Value, version: u32) -> Value {
    let mut manifest = next_version(base);
    manifest["version"] = json!(version);
    manifest["ops"] = json!([{"module":"mock","op":"echo"}]);
    manifest
}

fn start(dir: &Path, consent: Arc<MockConsent>) -> Module {
    let config = ModuleConfig {
        store_path: dir.join("basal.db"),
        durability: Durability::default(),
        runtime: Config {
            clock: Clock::manual(common::T0),
            install_gate: InstallGate::Off,
            ..Config::default()
        },
        pool: common::pool_config(&Options::default()),
        engine: Default::default(),
        dry_run: DryRunConfig::new(dir.join("dry-run")),
    };
    let spawner = Arc::new(ProcessSpawner::new(&config.pool));
    Module::start(
        config,
        hosts(Arc::new(MockCatalog::standard()), consent),
        spawner,
    )
    .unwrap()
}

#[test]
fn persona_off_filing_defers_register_and_repeats_on_after_restart() {
    let id = "off-filing-restart";
    let dir = common::scratch(id);
    let consent = Arc::new(MockConsent::new());
    let module = start(&dir, consent.clone());
    let base = package(id);
    assert_eq!(
        register(&module, &base).unwrap()["approval"]["kind"],
        "persona"
    );
    assert_eq!(switch(&module, id, false)["cards"], json!([]));
    let pending = growth(&base, 2);
    let mut reply = register(&module, &pending).unwrap();
    assert_eq!(reply["state"], "pending");
    assert_eq!(reply["outcome"], "deferred_persona_off");
    assert_eq!(reply["card_id"], Value::Null);
    assert_eq!(reply["attempt"], Value::Null);
    assert_eq!(reply["persona"]["card"], "deferred_persona_off");
    assert_eq!(reply["persona"]["reason"], "persona_grew");
    assert_eq!(
        reply.as_object_mut().unwrap().remove("new"),
        Some(json!(true))
    );
    reply.as_object_mut().unwrap().remove("persona").unwrap();
    let mut plain = module
        .handle(
            &Caller::Core,
            "package.register",
            json!({"script":SCRIPT,"manifest":pending.to_string()}),
        )
        .unwrap();
    assert_eq!(
        plain.as_object_mut().unwrap().remove("new"),
        Some(json!(false))
    );
    assert_eq!(plain, reply);
    assert_eq!(package_cards(&module), 0);
    assert!(consent.cards().is_empty());
    drop(module);

    let module = start(&dir, consent.clone());
    let on = switch(&module, id, true);
    assert_eq!(on["changed"], true);
    assert_eq!(on["cards"], json!([{"version":2,"outcome":"filed"}]));
    let again = switch(&module, id, true);
    assert_eq!(again["changed"], false);
    assert_eq!(again["instances"], 0);
    assert_eq!(
        again["cards"],
        json!([{"version":2,"outcome":"card_raised"}])
    );
    assert_eq!(consent.cards().len(), 1);
    let card_id = &consent.cards()[0].card_id;
    switch(&module, id, false);
    let filed = register(&module, &pending).unwrap();
    assert_eq!(filed["outcome"], "card_raised");
    assert_eq!(filed["card_id"], *card_id);
    assert_eq!(filed["persona"]["card"], "filed");
    assert_eq!(consent.raise_count(card_id), 1);
    assert!(consent.decide(card_id, CardDecision::Approve, "operator"));
    assert_eq!(switch(&module, id, true)["cards"], json!([]));
    assert_eq!(switch(&module, id, true)["cards"], json!([]));
    drop(module);
    std::fs::remove_dir_all(dir).unwrap();
}

fn package_cards(module: &Module) -> u32 {
    module
        .rt
        .store()
        .read(|conn| Ok(conn.query_row("SELECT COUNT(*) FROM package_cards", [], |r| r.get(0))?))
        .unwrap()
}

#[test]
fn persona_off_filing_recovers_two_versions_after_the_on_commit() {
    let id = "off-filing-cut";
    let dir = common::scratch(id);
    let consent = Arc::new(MockConsent::new());
    let module = start(&dir, consent.clone());
    let base = package(id);
    register(&module, &base).unwrap();

    // Reserve v3, then stop before the request can be stored. Recovery must
    // use the reservation instead of advancing its attempt number.
    let v3 = growth(&base, 3);
    let p = serde_json::from_value(person()).unwrap();
    let rt = &module.rt;
    rt.register_package_with_persona(
        basal_core::packages::PackageRegistrar::Reconciler(
            basal_core::packages::PackageReconciler::Core,
        ),
        SCRIPT,
        &v3.to_string(),
        Some(basal_core::install_policy::PersonaIntake::read(
            &p,
            module.install_settings_for_test(),
        )),
    )
    .unwrap();
    let (provider, _) = consent.install_catalog().unwrap();
    rt.begin_install_filing(
        basal_host::consent::InstallKind::Package,
        id,
        3,
        &provider,
        &Value::Null,
        basal_core::cards::FilingOrigin::Basal,
    )
    .unwrap();
    switch(&module, id, false);
    let deferred = register(&module, &v3).unwrap();
    assert_eq!(deferred["outcome"], "deferred_persona_off");
    assert_eq!(deferred["attempt"], 1);
    assert_eq!(
        register(&module, &growth(&base, 2)).unwrap()["outcome"],
        "deferred_persona_off"
    );

    // Stop just after the on transaction, without entering the sweep.
    assert_eq!(
        rt.switch_persona(id, person()["id"].as_str().unwrap(), true, "operator")
            .unwrap(),
        Some((true, 0))
    );
    assert!(consent.cards().is_empty());
    rt.store().cut();
    drop(module);

    let module = start(&dir, consent.clone());
    let repeat = switch(&module, id, true);
    assert_eq!(repeat["changed"], false);
    assert_eq!(repeat["instances"], 0);
    assert_eq!(
        repeat["cards"],
        json!([{"version":2,"outcome":"filed"},{"version":3,"outcome":"filed"}])
    );
    assert_eq!(package_cards(&module), 2);
    assert_eq!(consent.cards().len(), 2);
    assert_eq!(register(&module, &v3).unwrap()["attempt"], 1);
    assert_eq!(
        switch(&module, id, true)["cards"],
        json!([{"version":2,"outcome":"card_raised"},{"version":3,"outcome":"card_raised"}])
    );
    for card in consent.cards() {
        assert_eq!(consent.raise_count(&card.card_id), 1);
    }
    drop(module);
    std::fs::remove_dir_all(dir).unwrap();
}

type Pause = (Sender<()>, Receiver<()>);

#[derive(Default)]
struct ProbeConsent {
    inner: MockConsent,
    catalog_reads: AtomicUsize,
    pause: Mutex<Option<Pause>>,
    lose_next_reply: AtomicBool,
    unconfirmed: Mutex<Option<(u32, Value)>>,
}

impl ProbeConsent {
    fn pause_catalog(&self) -> (Receiver<()>, Sender<()>) {
        let (entered, did_enter) = mpsc::channel();
        let (resume, wait) = mpsc::channel();
        assert!(
            self.pause
                .lock()
                .unwrap()
                .replace((entered, wait))
                .is_none()
        );
        (did_enter, resume)
    }

    fn fixture(self: &Arc<Self>, tag: &str) -> Fixture {
        fixture(
            tag,
            Options {
                hosts: Some(hosts(Arc::new(MockCatalog::standard()), self.clone())),
                ..Options::default()
            },
        )
    }
}

impl Consent for ProbeConsent {
    fn install_catalog(&self) -> Result<(String, Vec<Value>), ConsentError> {
        self.catalog_reads.fetch_add(1, Ordering::Relaxed);
        let pause = self.pause.lock().unwrap().take();
        if let Some((entered, resume)) = pause {
            entered.send(()).unwrap();
            resume.recv_timeout(Duration::from_secs(5)).unwrap();
        }
        self.inner.install_catalog()
    }

    fn file_install(
        &self,
        provider: &str,
        request: &Value,
        card: &InstallCard,
    ) -> Result<String, WireError> {
        let mut unconfirmed = self.unconfirmed.lock().unwrap();
        if self.lose_next_reply.swap(false, Ordering::Relaxed) {
            assert!(
                unconfirmed
                    .replace((card.version, request.clone()))
                    .is_none()
            );
            return Err(WireError::Unknown("test provider reply was lost".into()));
        }
        if unconfirmed
            .as_ref()
            .is_some_and(|(version, _)| *version == card.version)
        {
            let (_, previous_request) = unconfirmed.take().unwrap();
            assert_eq!(*request, previous_request);
        }
        drop(unconfirmed);
        self.inner.file_install(provider, request, card)
    }

    fn attach(&self, sink: Arc<dyn DecisionSink>) {
        self.inner.attach(sink);
    }
}

#[test]
fn persona_off_filing_fences_paused_register_and_on_sweep() {
    for sweep in [false, true] {
        let id = if sweep {
            "off-filing-pause-sweep"
        } else {
            "off-filing-pause-register"
        };
        let consent = Arc::new(ProbeConsent::default());
        let f = consent.fixture(id);
        let module = &f.module;
        let base = package(id);
        register(module, &base).unwrap();
        let v2 = growth(&base, 2);
        if sweep {
            switch(module, id, false);
            assert_eq!(
                register(module, &v2).unwrap()["outcome"],
                "deferred_persona_off"
            );
            assert_eq!(consent.catalog_reads.load(Ordering::Relaxed), 0);
        }
        let (entered, resume) = consent.pause_catalog();
        let reply = std::thread::scope(|scope| {
            let racing = scope.spawn(|| {
                if sweep {
                    switch(module, id, true)
                } else {
                    register(module, &v2).unwrap()
                }
            });
            entered.recv_timeout(Duration::from_secs(5)).unwrap();
            assert_eq!(switch(module, id, false)["changed"], true);
            resume.send(()).unwrap();
            racing.join().unwrap()
        });
        if sweep {
            assert_eq!(
                reply["cards"],
                json!([{"version":2,"outcome":"deferred_persona_off"}])
            );
        } else {
            assert_eq!(reply["outcome"], "deferred_persona_off");
        }
        assert_eq!(package_cards(module), 0);
        assert!(consent.inner.cards().is_empty());
        assert_eq!(
            switch(module, id, true)["cards"],
            json!([{"version":2,"outcome":"filed"}])
        );
        let cards = consent.inner.cards();
        assert_eq!(cards.len(), 1);
        assert_eq!(consent.inner.raise_count(&cards[0].card_id), 1);
        assert_eq!(register(module, &v2).unwrap()["attempt"], 1);
    }
}

#[test]
fn persona_off_filing_reports_stale_and_failure_without_stopping_the_sweep() {
    let id = "off-filing-sweep-outcomes";
    let consent = Arc::new(ProbeConsent::default());
    let f = consent.fixture(id);
    let module = &f.module;
    let base = package(id);
    register(module, &base).unwrap();
    switch(module, id, false);
    for version in [2, 4, 5] {
        assert_eq!(
            register(module, &growth(&base, version)).unwrap()["outcome"],
            "deferred_persona_off"
        );
    }
    let mut v3 = next_version(&base);
    v3["version"] = json!(3);
    assert_eq!(
        register(module, &v3).unwrap()["approval"]["kind"],
        "persona"
    );
    consent.lose_next_reply.store(true, Ordering::Relaxed);
    assert_eq!(
        switch(module, id, true)["cards"],
        json!([
            {"version":2,"outcome":"stale"},
            {"version":4,"outcome":"consent_unavailable"},
            {"version":5,"outcome":"filed"},
        ])
    );
    let cards = consent.inner.cards();
    assert_eq!(
        cards.iter().map(|card| card.version).collect::<Vec<_>>(),
        [5]
    );
    assert!(
        consent
            .inner
            .decide(&cards[0].card_id, CardDecision::Reject, "operator")
    );
    switch(module, id, false);
    let catalog_reads = consent.catalog_reads.load(Ordering::Relaxed);
    let deferred = register(module, &growth(&base, 4)).unwrap();
    assert_eq!(deferred["outcome"], "deferred_persona_off");
    assert_eq!(deferred["attempt"], 1);
    assert_eq!(deferred["card_id"], Value::Null);
    assert_eq!(consent.catalog_reads.load(Ordering::Relaxed), catalog_reads);
    assert_eq!(
        switch(module, id, true)["cards"],
        json!([
            {"version":2,"outcome":"stale"},
            {"version":4,"outcome":"filed"},
            {"version":5,"outcome":"declined"},
        ])
    );
    assert!(consent.unconfirmed.lock().unwrap().is_none());
    assert_eq!(consent.inner.raise_count(&cards[0].card_id), 1);
}
