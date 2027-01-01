use super::*;
use basal_core::{Clock, Config, Durability, NoHooks, Store};
use basal_host::catalog_snapshot::CatalogSnapshot;
use basal_host::transport::WireError;
use basal_host::{MockCatalog, mock::MockHost};
use serde_json::{Value, json};
use std::sync::mpsc::{self, Receiver, Sender};
use tempfile::TempDir;

const LOCAL: &str = "01010101010101010101010101010101";
const ASSIGNMENT: &str = "rule-gmail";
const NOW: i64 = 10_000;
const TEST_DEADLINE: Duration = Duration::from_secs(10);

type Listener = Arc<dyn Fn() + Send + Sync>;

#[derive(Default)]
struct Peer {
    catalog: Mutex<Option<Arc<CatalogSnapshot>>>,
    listeners: Mutex<Vec<Listener>>,
    calls: Mutex<Vec<&'static str>>,
    submitted: Mutex<Option<Value>>,
    registry_down: Mutex<bool>,
    held_registry: Mutex<Option<(Sender<()>, Receiver<()>)>>,
    batch: bool,
}

impl Peer {
    fn set_catalog(&self, registry: bool, inbox_spawn: Option<u64>, unrelated_spawn: u64) {
        let mut modules = vec![
            json!({"module_id":"entorhinal", "state":"running", "capabilities":{
                "provides": if registry { vec![REGISTRY_CAPABILITY] } else { vec![] }
            }}),
            json!({"module_id":"plexus", "state":"running", "capabilities":{"provides":["mail-source/v1"]}}),
            json!({"module_id":"unrelated", "module_version":"1.0.0", "spawn":unrelated_spawn}),
        ];
        if let Some(spawn) = inbox_spawn {
            modules.push(
                json!({"module_id":CORE_MODULE, "state":"running", "spawn":spawn,
                "capabilities":{"provides":[INBOX_CAPABILITY]}}),
            );
        }
        *lock(&self.catalog) =
            Some(CatalogSnapshot::from_value(json!({"modules":modules})).unwrap());
        self.notify_catalog_listeners();
    }

    fn notify_catalog_listeners(&self) {
        let listeners = lock(&self.listeners).clone();
        for notify in listeners {
            notify();
        }
    }

    fn take_calls(&self) -> Vec<&'static str> {
        std::mem::take(&mut *lock(&self.calls))
    }
}

impl Transport for Peer {
    fn on_catalog_change(&self, notify: Listener) {
        lock(&self.listeners).push(notify);
    }

    fn cached_catalog_snapshot(&self) -> Option<Arc<CatalogSnapshot>> {
        lock(&self.catalog).clone()
    }

    fn catalog(&self) -> Result<Value, WireError> {
        panic!("the worker must not request the module catalog")
    }

    fn management(&self, _: &str, _: &str, _: Value) -> Result<Value, WireError> {
        panic!("Mail requests must have a deadline")
    }

    fn management_with_timeout(
        &self,
        module: &str,
        method: &str,
        params: Value,
        timeout: Duration,
    ) -> Result<Value, WireError> {
        assert!(!timeout.is_zero() && timeout <= Duration::from_secs(5));
        let (name, reply) = match (module, method) {
            ("entorhinal", "mail.active") => {
                assert_eq!(params, json!({}));
                let held = lock(&self.held_registry).take();
                if let Some((entered, release)) = held {
                    entered.send(()).unwrap();
                    release.recv_timeout(TEST_DEADLINE).unwrap();
                }
                let answer = if *lock(&self.registry_down) {
                    Err(WireError::Unreadable("registry unavailable".into()))
                } else {
                    Ok(json!({"assignments":[{
                        "assignment_id":ASSIGNMENT, "agent_id":"owner", "source":"gmail",
                        "computer_id":LOCAL, "module_id":"plexus", "address":"mail@example.test", "revision":"7"
                    }], "residence_revision":"12", "log_position":"42", "sync_state":"current"}))
                };
                ("registry", answer)
            }
            ("plexus", "mail.next_batch") => {
                assert_eq!(params["assignment_id"], ASSIGNMENT);
                assert_eq!(params["revision"], "7");
                let answer = if self.batch && params["accepted_position"].is_null() {
                    json!({"outcome":"batch", "position":"next", "batch_ref":"reference", "count":2, "checked_at_ms":NOW})
                } else {
                    json!({"outcome":"nothing", "position":params["accepted_position"], "more":false})
                };
                ("source", Ok(answer))
            }
            (CORE_MODULE, "mail_notice.read") => {
                let submitted = lock(&self.submitted);
                let answer = match submitted.as_ref() {
                    Some(submitted) => {
                        assert_eq!(params["batch_id"], submitted["batch_id"]);
                        json!({"state":"delivered", "accepted_at_ms":NOW})
                    }
                    None => json!({"state":"unknown"}),
                };
                ("read", Ok(answer))
            }
            (CORE_MODULE, "mail_notice.submit") => {
                assert_eq!(params["assignment_id"], ASSIGNMENT);
                assert_eq!(params["count"], 2);
                *lock(&self.submitted) = Some(params.clone());
                (
                    "submit",
                    Ok(json!({"state":"accepted", "accepted_at_ms":NOW, "replayed":false})),
                )
            }
            _ => panic!("unexpected request: {module} {method}"),
        };
        lock(&self.calls).push(name);
        reply
    }

    fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
        panic!("Mail does not call tools")
    }
}

struct Fixture {
    rt: Runtime,
    peer: Arc<Peer>,
    fatal: Fatal,
    _dir: TempDir,
}

impl Fixture {
    fn new(batch: bool) -> Self {
        let dir = TempDir::new().unwrap();
        let rt = Runtime::new(
            Arc::new(Store::open(dir.path().join("mail.db"), Durability::throwaway()).unwrap()),
            Arc::new(MockHost::new()),
            Arc::new(MockCatalog::standard()),
            Arc::new(NoHooks),
            None,
            Config {
                clock: Clock::manual(NOW),
                ..Config::default()
            },
        )
        .unwrap();
        Self {
            rt,
            peer: Arc::new(Peer {
                batch,
                ..Peer::default()
            }),
            fatal: Fatal::new(),
            _dir: dir,
        }
    }

    fn start(&self) -> (Worker, Receiver<Option<Duration>>) {
        let (idle, wait) = mpsc::channel();
        let worker = Worker::spawn(
            self.rt.clone(),
            self.peer.clone(),
            LOCAL.into(),
            &self.fatal,
            move |signals, timeout| {
                let _ = idle.send(timeout);
                // The runtime has a manual clock. Only the test can advance it;
                // injected signals wake the worker without a real-time timer.
                signals.wait_for(None)
            },
        );
        (worker, wait)
    }

    fn idle(&self, wait: &Receiver<Option<Duration>>) -> Option<Duration> {
        wait.recv_timeout(TEST_DEADLINE)
            .unwrap_or_else(|e| panic!("worker did not wait: {e}; fatal: {:?}", self.fatal.get()))
    }
}

fn hint(worker: &Worker, module_id: &'static str, assignment_id: &str, revision: u64) {
    worker.signals.hint(crate::events::MailHint {
        module_id,
        assignment_id: assignment_id.into(),
        revision,
    });
}

#[test]
fn submits_a_batch_only_once_across_worker_restart() {
    let f = Fixture::new(true);
    f.peer.set_catalog(true, Some(1), 1);
    let (worker, wait) = f.start();
    f.idle(&wait);
    assert_eq!(
        f.peer.take_calls(),
        ["registry", "source", "read", "submit"]
    );
    drop(worker);

    let (_worker, wait) = f.start();
    assert!(f.idle(&wait).is_some());
    // The durable acceptance keeps the worker from drawing the same batch
    // again, even before a receipt lookup could suppress a second submit.
    assert_eq!(f.peer.take_calls(), ["registry"]);
}

#[test]
fn waits_without_requests_until_both_capabilities_are_present() {
    let f = Fixture::new(false);
    f.peer.set_catalog(true, None, 1);
    let (_worker, wait) = f.start();
    assert_eq!(f.idle(&wait), None);
    assert!(f.peer.take_calls().is_empty());

    f.peer.set_catalog(true, Some(1), 1);
    assert!(f.idle(&wait).is_some());
    assert_eq!(f.peer.take_calls(), ["registry", "source"]);

    f.peer.set_catalog(false, Some(1), 1);
    assert_eq!(f.idle(&wait), None);
    assert!(f.peer.take_calls().is_empty());
    f.peer.set_catalog(true, Some(1), 1);
    assert!(f.idle(&wait).is_some());
    assert_eq!(f.peer.take_calls(), ["registry", "source"]);
}

#[test]
fn only_mail_registrations_refresh_on_catalog_change() {
    let f = Fixture::new(false);
    f.peer.set_catalog(true, Some(1), 1);
    let (_worker, wait) = f.start();
    f.idle(&wait);
    assert_eq!(f.peer.take_calls(), ["registry", "source"]);

    *lock(&f.peer.catalog) = None;
    f.peer.notify_catalog_listeners();
    assert_eq!(f.idle(&wait), None);
    assert!(f.peer.take_calls().is_empty());

    f.peer.set_catalog(true, Some(1), 2);
    f.idle(&wait);
    assert!(f.peer.take_calls().is_empty());

    f.peer.set_catalog(true, Some(2), 2);
    f.idle(&wait);
    assert_eq!(f.peer.take_calls(), ["registry", "source"]);
}

#[test]
fn hints_must_match_the_assignment_and_its_source() {
    let f = Fixture::new(false);
    f.peer.set_catalog(true, Some(1), 1);
    let (worker, wait) = f.start();
    f.idle(&wait);
    assert_eq!(f.peer.take_calls(), ["registry", "source"]);

    hint(&worker, "cerebellum", ASSIGNMENT, 7);
    f.idle(&wait);
    assert!(f.peer.take_calls().is_empty());

    hint(&worker, "plexus", "unknown-assignment", 8);
    f.idle(&wait);
    assert!(f.peer.take_calls().is_empty());

    hint(&worker, "plexus", ASSIGNMENT, 7);
    f.idle(&wait);
    assert_eq!(f.peer.take_calls(), ["source"]);
}

#[test]
fn hint_while_registry_is_unreadable_redraws_when_it_returns() {
    let f = Fixture::new(false);
    f.peer.set_catalog(true, Some(1), 1);
    let (worker, wait) = f.start();
    f.idle(&wait);
    assert_eq!(f.peer.take_calls(), ["registry", "source"]);

    *lock(&f.peer.registry_down) = true;
    // A newer revision requests a snapshot without marking all sources dirty.
    hint(&worker, "plexus", ASSIGNMENT, 8);
    let retry = f
        .idle(&wait)
        .expect("the failed read should schedule a retry");
    assert_eq!(f.peer.take_calls(), ["registry"]);

    hint(&worker, "plexus", ASSIGNMENT, 7);
    assert_eq!(f.idle(&wait), Some(retry));
    assert!(f.peer.take_calls().is_empty());

    *lock(&f.peer.registry_down) = false;
    f.rt.config().clock.advance(retry.as_millis() as i64);
    // An unrelated catalog wake moves the manually clocked worker past the retry
    // deadline; it must not independently force a redraw.
    f.peer.set_catalog(true, Some(1), 2);
    f.idle(&wait);
    assert_eq!(f.peer.take_calls(), ["registry", "source"]);
}

#[test]
fn drop_joins_the_in_flight_call_without_starting_another() {
    let f = Fixture::new(false);
    f.peer.set_catalog(true, Some(1), 1);
    let (entered, in_call) = mpsc::channel();
    let (release, blocked) = mpsc::channel();
    *lock(&f.peer.held_registry) = Some((entered, blocked));
    let (worker, _wait) = f.start();
    in_call.recv_timeout(TEST_DEADLINE).unwrap();

    let signals = worker.signals();
    let (done, dropped) = mpsc::channel();
    let join = std::thread::spawn(move || {
        drop(worker);
        done.send(()).unwrap();
    });
    assert_eq!(signals.wait(TEST_DEADLINE), MailWait::Stopped);
    assert_eq!(dropped.try_recv(), Err(mpsc::TryRecvError::Empty));
    release.send(()).unwrap();
    dropped.recv_timeout(TEST_DEADLINE).unwrap();
    join.join().unwrap();
    assert_eq!(f.peer.take_calls(), ["registry"]);
    assert!(f.fatal.get().is_none());
}

#[test]
fn the_service_starts_the_worker_only_with_a_machine_id() {
    let f = Fixture::new(false);
    f.peer.set_catalog(false, None, 1);
    for (machine_id, starts) in [(None, false), (Some(""), false), (Some(LOCAL), true)] {
        let mut wakes = crate::events::ReaderWakes::default();
        let worker = crate::serve::start_assigned_mail(
            &f.rt,
            &(f.peer.clone() as Arc<dyn Transport>),
            machine_id,
            &f.fatal,
            &mut wakes,
        );
        assert_eq!(worker.is_some(), starts, "{machine_id:?}");
        assert_eq!(wakes.mail.is_some(), starts, "{machine_id:?}");
    }
    assert!(f.peer.take_calls().is_empty());
}
