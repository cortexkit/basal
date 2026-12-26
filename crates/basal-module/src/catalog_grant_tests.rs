//! A flow from the Catalog that lost a permission starts again when the
//! provider says the permission is back.
use super::*;
use basal_core::{Actor, Runtime};
use basal_host::flow_scope::{RegisteredScope, catalog_flow_route_key, flow_route_key};
use std::collections::{BTreeSet, HashSet};

/// A provider that always says yes, but can be asked only on a route that the
/// access publisher registered.
#[derive(Default)]
struct GrantHost {
    routes: Mutex<BTreeSet<String>>,
    asked: Mutex<Vec<String>>,
    while_asking: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl basal_host::Host for GrantHost {
    fn configure_flow(&self, route: &str, scope: Option<RegisteredScope>) {
        let mut routes = self.routes.lock().unwrap();
        match scope {
            Some(_) => routes.insert(route.into()),
            None => routes.remove(route),
        };
    }
    fn flow_head_configured(&self, route: &str) -> bool {
        self.routes.lock().unwrap().contains(route)
    }
    fn retain_flow_routes(&self, _: &str, live: &HashSet<String>) {
        self.routes
            .lock()
            .unwrap()
            .retain(|route| live.contains(route));
    }
    fn grant_would_ask(
        &self,
        _: &str,
        route: &str,
        agent: Option<&str>,
        provider: &str,
        grant: &str,
    ) -> Result<bool, basal_host::TransportError> {
        assert_not_in_store_write();
        assert!(self.flow_head_configured(route), "no scope under {route}");
        assert_eq!((agent, provider, grant), (Some(AGENT), "plexus", "g1"));
        self.asked.lock().unwrap().push(route.into());
        if let Some(change) = self.while_asking.lock().unwrap().take() {
            change();
        }
        Ok(true)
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

struct Paused {
    f: Fixture,
    peer: Arc<CardPeer>,
    host: Arc<GrantHost>,
    publisher: basal_core::flow_scope::ScopePublisher,
    flow: String,
}

impl Paused {
    /// Installs `manifest`, starts one flow of it with `start`, publishes its
    /// scope, and stops it as a refused permission does.
    fn new(
        manifest: Value,
        start: impl FnOnce(&Fixture, &CardPeer, &CoreConsent) -> Value,
    ) -> Self {
        let f = Fixture::new();
        install(&f, manifest, "return 1;");
        let peer = Arc::new(CardPeer::new(&f.entorhinal.db));
        let consent = Arc::new(CoreConsent::new(peer.clone()));
        let host = Arc::new(GrantHost::default());
        let f = reopen(f, consent.clone(), host.clone(), false);
        let authority: Arc<dyn Transport> = peer.clone();
        f.module.rt.start_flow_scope_authority(&authority);
        let started = start(&f, &peer, &consent);
        let mut paused = Self {
            flow: started["flow_id"].as_str().unwrap().to_owned(),
            f,
            peer,
            host,
            publisher: Default::default(),
        };
        paused.publish();
        let rt = paused.rt();
        rt.disable_flow(&paused.flow, &Actor::Core, "grant_lost")
            .unwrap();
        rt.store()
            .write(|tx| {
                tx.execute(
                    "INSERT INTO flow_grant_losses(flow_id,provider,grant_key,grant_label,echoable,run_id,version,state,next_poll_at,lost_at)
                     VALUES (?1,'plexus','g1','Read access',1,'run',1,'polling',0,0)",
                    [&paused.flow],
                )?;
                Ok(())
            })
            .unwrap();
        assert_eq!(paused.state(), state("disabled", Some("basal"), "polling"));
        paused
    }

    /// A copy that the Catalog install approved, and its install id.
    fn approved_by_catalog() -> (Self, String) {
        let mut install = String::new();
        let paused = Self::new(bound_manifest(1), |f, _, _| {
            let ensured = ensure(&f.module, ensure_params(1)).unwrap();
            install = catalog_install_serving(&f.module, ensured["flow_id"].as_str().unwrap(), 1);
            ensured
        });
        (paused, install)
    }

    /// A copy that the person approved with a card, and its install id.
    fn approved_by_card() -> (Self, String) {
        let mut install = String::new();
        let paused = Self::new(manifest(1), |f, peer, consent| {
            let pending = ensure(&f.module, ensure_params(1)).unwrap();
            let card = filed(&f.module, &pending);
            install = read_state(&f.module, card).1;
            peer.answer(1, Some("approve"));
            consent.poll_once().unwrap();
            pending
        });
        (paused, install)
    }

    fn rt(&self) -> &Runtime {
        &self.f.module.rt
    }

    fn publish(&mut self) {
        assert!(
            !self
                .publisher
                .reconcile(&self.f.module.rt, self.peer.as_ref())
        );
    }

    fn asked(&self) -> Vec<String> {
        self.host.asked.lock().unwrap().clone()
    }

    /// The flow's state, who stopped it, and the state of its lost permission.
    fn state(&self) -> (String, Option<String>, String) {
        self.rt()
            .store()
            .read(|c| {
                Ok(c.query_row(
                    "SELECT f.state,f.disabled_by,l.state FROM flows f JOIN flow_grant_losses l USING(flow_id) WHERE f.flow_id=?1",
                    [&self.flow],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )?)
            })
            .unwrap()
    }
}

fn state(flow: &str, by: Option<&str>, loss: &str) -> (String, Option<String>, String) {
    (flow.into(), by.map(str::to_owned), loss.into())
}

#[test]
fn a_returned_permission_restarts_a_copy_that_the_catalog_install_approved() {
    let (paused, install) = Paused::approved_by_catalog();
    assert_eq!(paused.rt().poll_lost_grants().unwrap(), 1);
    assert_eq!(
        paused.asked(),
        [catalog_flow_route_key(&paused.flow, 1, &install)]
    );
    assert_eq!(paused.state(), state("enabled", None, "restored"));
}

#[test]
fn a_returned_permission_restarts_a_copy_that_a_card_approved() {
    let (paused, install) = Paused::approved_by_card();
    assert_eq!(paused.rt().poll_lost_grants().unwrap(), 1);
    assert_eq!(
        paused.asked(),
        [catalog_flow_route_key(&paused.flow, 1, &install)]
    );
    assert_eq!(paused.state(), state("enabled", None, "restored"));
}

#[test]
fn a_returned_permission_restarts_an_instance_of_a_catalog_template() {
    use basal_core::schedule::spec::with_system_zone_for_test;

    let paused = Paused::new(defaulted_cron_manifest(1), |f, _, _| {
        with_system_zone_for_test(Some("Europe/Madrid"), || {
            instantiate_defaulted_catalog_template(f).unwrap()
        })
    });
    assert_eq!(paused.rt().poll_lost_grants().unwrap(), 1);
    assert_eq!(paused.asked(), [flow_route_key(&paused.flow, 1)]);
    assert_eq!(paused.state(), state("enabled", None, "restored"));
}

#[test]
fn an_answer_for_a_replaced_install_restarts_nothing() {
    const REPLACEMENT: &str = "install-fixture-replacement";
    let (mut paused, install) = Paused::approved_by_card();
    let rt = paused.rt().clone();
    let flow = paused.flow.clone();
    *paused.host.while_asking.lock().unwrap() = Some(Box::new(move || {
        rt.store()
            .write(|tx| {
                tx.execute(
                    "UPDATE catalog_copies SET serving_install_id=?2 WHERE flow_id=?1",
                    [flow.as_str(), REPLACEMENT],
                )?;
                Ok(())
            })
            .unwrap();
    }));
    assert_eq!(paused.rt().poll_lost_grants().unwrap(), 1);
    assert_eq!(paused.state(), state("disabled", Some("basal"), "polling"));

    // The next check asks for the install that serves now.
    paused.publish();
    paused.rt().config().clock.advance(1_000);
    assert_eq!(paused.rt().poll_lost_grants().unwrap(), 1);
    assert_eq!(
        paused.asked(),
        [install.as_str(), REPLACEMENT].map(|id| catalog_flow_route_key(&paused.flow, 1, id))
    );
    assert_eq!(paused.state(), state("enabled", None, "restored"));
}

#[test]
fn a_returned_permission_does_not_undo_a_persons_stop() {
    let (paused, _) = Paused::approved_by_card();
    let rt = paused.rt().clone();
    let flow = paused.flow.clone();
    *paused.host.while_asking.lock().unwrap() = Some(Box::new(move || {
        rt.disable_flow(&flow, &Actor::Operator("person".into()), "manual stop")
            .unwrap();
    }));
    assert_eq!(paused.rt().poll_lost_grants().unwrap(), 1);
    assert_eq!(
        paused.state(),
        state("disabled", Some("operator:person"), "restored")
    );
}

/// The check for a lost permission ends when a new version serves, so the
/// version itself has to turn the copy on again.
#[test]
fn a_new_version_restarts_a_copy_unless_a_person_stopped_it() {
    #[derive(Clone, Copy, Debug)]
    enum Stop {
        None,
        Person,
        KeepDisabled,
    }
    for by_card in [false, true] {
        for stop in [Stop::None, Stop::Person, Stop::KeepDisabled] {
            // The Catalog install approves the first copy's update again. The
            // second one's update asks for nothing new, so its card still counts.
            let (paused, mut next) = if by_card {
                let mut next = manifest(2);
                next["changes"] = json!("Return another number.");
                (Paused::approved_by_card().0, next)
            } else {
                (Paused::approved_by_catalog().0, bound_manifest(2))
            };
            next["trigger"]["schedule"]["interval"] = json!("2m");
            let expected = match stop {
                Stop::None => state("enabled", None, "cleared"),
                Stop::Person => {
                    paused
                        .rt()
                        .disable_flow(
                            &paused.flow,
                            &Actor::Operator("person".into()),
                            "manual stop",
                        )
                        .unwrap();
                    state("disabled", Some("operator:person"), "cleared")
                }
                Stop::KeepDisabled => {
                    assert!(
                        paused
                            .rt()
                            .stop_grant_polling(&paused.flow, "plexus", "g1")
                            .unwrap()
                    );
                    state("disabled", Some("basal"), "stopped")
                }
            };
            paused
                .f
                .generation(2, vec![paused.f.version(NAME, "2.0.0", next, "return 2;")]);
            paused.f.apply().unwrap();
            assert_eq!(paused.rt().poll_lost_grants().unwrap(), 0);
            assert!(paused.asked().is_empty());

            let (version, scheduled): (u32, bool) = paused
                .rt()
                .store()
                .read(|c| {
                    Ok(c.query_row(
                        "SELECT f.approved_version,s.version=2 AND s.state='active' FROM flows f JOIN schedules s USING(flow_id) WHERE f.flow_id=?1",
                        [&paused.flow],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )?)
                })
                .unwrap();
            assert_eq!(version, 2, "by_card={by_card} {stop:?}");
            assert_eq!(
                scheduled,
                expected.0 == "enabled",
                "by_card={by_card} {stop:?}"
            );
            assert_eq!(paused.state(), expected, "by_card={by_card} {stop:?}");
        }
    }
}
