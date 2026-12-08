use super::{test_support::Call, *};
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::{Mutex, mpsc},
};

const PACKAGE: &str = "example--flow";
const ITEM: &str = "@example/flow";
const COMPUTER: &str = "source";

#[derive(Default)]
struct Computer {
    floor: i64,
    entries: BTreeMap<(String, User), (i64, bool)>,
}

impl Computer {
    fn apply(&mut self, call: &Call) {
        match call {
            Call::Set(request) | Call::Clear(request) => {
                let key = (
                    request.report.package.package.clone(),
                    request.report.user.clone(),
                );
                let rev = request.use_rev;
                if rev >= self.floor && self.entries.get(&key).is_none_or(|(last, _)| rev >= *last)
                {
                    self.entries
                        .insert(key, (rev, matches!(call, Call::Set(_))));
                }
            }
            Call::Sync(request) if request.use_rev >= self.floor => {
                self.floor = request.use_rev;
                self.entries.retain(|_, (rev, _)| *rev > request.use_rev);
                for entry in &request.uses {
                    self.entries
                        .entry((entry.package.package.clone(), entry.user.clone()))
                        .or_insert((request.use_rev, true));
                }
            }
            Call::Sync(_) => {}
        }
    }
}

pub(crate) fn identity(call: &Call) -> (&str, i64, &'static str) {
    match call {
        Call::Set(r) => (&r.computer_id, r.use_rev, "set"),
        Call::Clear(r) => (&r.computer_id, r.use_rev, "clear"),
        Call::Sync(r) => (&r.computer_id, r.use_rev, "sync"),
    }
}

const LOST: &str = "reply lost";
type Hook = Box<dyn FnOnce(&Call) -> Result<(), WireError> + Send>;

#[derive(Default)]
pub(crate) struct Index {
    computers: Mutex<BTreeMap<String, Computer>>,
    calls: Mutex<Vec<Call>>,
    before_delivery: Mutex<Option<Hook>>,
}

impl Index {
    fn receive(&self, call: &Call) -> Result<UseReply, WireError> {
        let hook = self.before_delivery.lock().unwrap().take();
        if let Some(hook) = hook {
            hook(call)?;
        }
        self.deliver(call);
        Ok(UseReply {
            generation: 1,
            incarnation: "first".into(),
            noop: false,
        })
    }

    fn deliver(&self, call: &Call) {
        self.computers
            .lock()
            .unwrap()
            .entry(identity(call).0.into())
            .or_default()
            .apply(call);
    }

    pub(crate) fn take_calls(&self) -> Vec<Call> {
        std::mem::take(&mut *self.calls.lock().unwrap())
    }

    pub(crate) fn contains(&self, package: &str, agent: &str) -> bool {
        let key = (package.into(), User::Agent { id: agent.into() });
        self.computers.lock().unwrap().values().any(|computer| {
            computer
                .entries
                .get(&key)
                .is_some_and(|(_, present)| *present)
        })
    }

    pub(crate) fn drain(&self, store: &Store, computer_id: &str) {
        let mut sender = Sender::new(store, self, computer_id);
        while sender.step().unwrap() {}
    }

    pub(crate) fn before(
        &self,
        hook: impl FnOnce(&Call) -> Result<(), WireError> + Send + 'static,
    ) {
        assert!(
            self.before_delivery
                .lock()
                .unwrap()
                .replace(Box::new(hook))
                .is_none()
        );
    }

    fn request(&self, call: Call) -> Result<UseReply, WireError> {
        let result = self.receive(&call);
        self.calls.lock().unwrap().push(call);
        result
    }
}

impl Client for Index {
    fn use_set(&self, request: &UseMutation) -> Result<UseReply, WireError> {
        self.request(Call::Set(request.clone()))
    }

    fn use_clear(&self, request: &UseMutation) -> Result<UseReply, WireError> {
        self.request(Call::Clear(request.clone()))
    }

    fn use_sync(&self, request: &UseSync) -> Result<UseReply, WireError> {
        self.request(Call::Sync(request.clone()))
    }
}

struct Fixture(PathBuf);

impl Fixture {
    fn new(name: &str) -> Self {
        Self(crate::test_support::timestamp_scratch(
            "catalog-use-delivery",
            name,
        ))
    }

    fn open(&self) -> Arc<Store> {
        Arc::new(Store::open(self.0.join("store.db"), crate::Durability::throwaway()).unwrap())
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.0).unwrap();
    }
}

fn install(store: &Store) {
    store.write(|tx| {
        tx.execute(
            "INSERT INTO catalog_installs(package,version,item_id,incarnation,code_hash,script,manifest,state_epoch,op_kinds,generation,installed)
             VALUES (?1,1,?2,'first',zeroblob(32),'','{}',0,'[]',1,1)",
            params![PACKAGE, ITEM],
        )?;
        Ok(())
    }).unwrap();
}

fn use_change(store: &Store, agent: &str, change: Change) {
    store.write(|tx| {
        match change {
            Change::Set => {
                tx.execute("INSERT INTO catalog_copies (flow_id,package,agent_id,intent,intent_seq,version)
                            VALUES (?1,?2,?1,'on',1,1)
                            ON CONFLICT(flow_id) DO UPDATE SET intent='on'", params![agent, PACKAGE])?;
                tx.execute("INSERT INTO flows (flow_id,owner,created_at,package,approved_version)
                            VALUES (?1,?1,0,?2,1) ON CONFLICT(flow_id) DO UPDATE SET removed=0", params![agent, PACKAGE])?;
            }
            Change::Clear => {
                assert_eq!(tx.execute("UPDATE flows SET removed=1 WHERE flow_id=?1", [agent])?, 1);
                tx.execute("UPDATE catalog_copies SET intent='off' WHERE flow_id=?1", [agent])?;
            }
        }
        append(tx, change, agent, PACKAGE, agent)?;
        Ok(())
    }).unwrap();
}

fn state(store: &Store) -> (i64, i64, bool, i64) {
    store.read(|c| Ok(c.query_row(
        "SELECT use_rev,synced_rev,use_dirty,(SELECT count(*) FROM catalog_use_calls) FROM catalog_generation",
        [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
    )?)).unwrap()
}

fn assert_order(index: &Index, expected: &[(&str, i64, &str)]) -> Vec<Call> {
    let calls = index.take_calls();
    assert_eq!(calls.iter().map(identity).collect::<Vec<_>>(), expected);
    calls
}

fn alice() -> Use {
    Use {
        package: PackageIncarnation {
            package: ITEM.into(),
            incarnation: "first".into(),
        },
        user: User::Agent { id: "alice".into() },
    }
}

#[test]
fn queued_revisions_are_sent_in_order_across_reopen() {
    let f = Fixture::new("order");
    let store = f.open();
    install(&store);
    let index = Index::default();
    let mut sender = Sender::new(&store, &index, COMPUTER);
    use_change(&store, "alice", Change::Set);
    use_change(&store, "alice", Change::Clear);
    use_change(&store, "bob", Change::Set);
    index.before({
        let store = store.clone();
        move |_| {
            use_change(&store, "bob", Change::Clear);
            Ok(())
        }
    });
    assert!(sender.step().unwrap());
    assert_eq!(state(&store), (4, 0, false, 3));
    drop(store);

    let store = f.open();
    index.drain(&store, COMPUTER);
    assert_order(
        &index,
        &[
            (COMPUTER, 1, "set"),
            (COMPUTER, 2, "clear"),
            (COMPUTER, 3, "set"),
            (COMPUTER, 4, "clear"),
            (COMPUTER, 4, "sync"),
        ],
    );
    assert_eq!(state(&store), (4, 4, false, 0));
}

#[test]
fn restart_after_claim_recovers_without_resending() {
    let f = Fixture::new("claim-crash");
    let store = f.open();
    install(&store);
    let index = Index::default();
    use_change(&store, "alice", Change::Set);
    let (change, request) = Sender::new(&store, &index, COMPUTER)
        .claim()
        .unwrap()
        .unwrap();
    assert_eq!(change, Change::Set);
    index.use_set(&request).unwrap();
    assert!(index.contains(ITEM, "alice"));
    assert_eq!(state(&store), (1, 0, true, 0));
    drop(store);

    let store = f.open();
    use_change(&store, "alice", Change::Clear);
    index.drain(&store, COMPUTER);
    assert_order(&index, &[(COMPUTER, 1, "set"), (COMPUTER, 2, "sync")]);
    assert!(!index.contains(ITEM, "alice"));
}

#[test]
fn lost_set_followed_by_remove_is_not_replayed_even_if_delivered_after_sync() {
    let f = Fixture::new("lost-set");
    let store = f.open();
    install(&store);
    let index = Index::default();
    let mut sender = Sender::new(&store, &index, COMPUTER);
    use_change(&store, "alice", Change::Set);
    index.before({
        let store = store.clone();
        move |_| {
            use_change(&store, "alice", Change::Clear);
            Err(WireError::TimedOut(LOST.into()))
        }
    });
    assert!(sender.step().unwrap());
    assert_eq!(state(&store), (2, 0, true, 1));
    while sender.step().unwrap() {}
    let calls = assert_order(&index, &[(COMPUTER, 1, "set"), (COMPUTER, 2, "sync")]);
    assert!(matches!(&calls[1], Call::Sync(sync) if sync.uses.is_empty()));
    index.deliver(&calls[0]);
    assert!(!index.contains(ITEM, "alice"));
    assert_eq!(state(&store), (2, 2, false, 0));
}

#[test]
fn lost_clear_and_failed_sync_are_reconciled_without_replaying_clear() {
    let f = Fixture::new("lost-clear");
    let store = f.open();
    install(&store);
    let index = Index::default();
    let mut sender = Sender::new(&store, &index, COMPUTER);
    use_change(&store, "alice", Change::Set);
    while sender.step().unwrap() {}
    assert!(index.contains(ITEM, "alice"));
    index.take_calls();

    use_change(&store, "alice", Change::Clear);
    index.before(|_| Err(WireError::TimedOut(LOST.into())));
    assert!(sender.step().unwrap());
    assert_eq!(state(&store), (2, 1, true, 0));
    index.before(|_| Err(WireError::TimedOut(LOST.into())));
    assert!(sender.step().is_err());
    assert!(index.contains(ITEM, "alice"));
    assert_eq!(state(&store), (2, 1, true, 0));
    while sender.step().unwrap() {}
    assert_order(
        &index,
        &[
            (COMPUTER, 2, "clear"),
            (COMPUTER, 2, "sync"),
            (COMPUTER, 2, "sync"),
        ],
    );
    assert!(!index.contains(ITEM, "alice"));
}

#[test]
fn old_snapshot_cannot_consume_a_removal_committed_during_sync() {
    let f = Fixture::new("snapshot-race");
    let store = f.open();
    install(&store);
    let index = Index::default();
    let mut sender = Sender::new(&store, &index, COMPUTER);
    use_change(&store, "alice", Change::Set);
    use_change(&store, "off", Change::Set);
    use_change(&store, "off", Change::Clear);
    store
        .write(|tx| {
            tx.execute(
                "INSERT INTO catalog_copies (flow_id,package,agent_id,intent,intent_seq)
                    VALUES ('intent',?1,'intent','on',1)",
                [PACKAGE],
            )?;
            request_sync(tx)
        })
        .unwrap();
    index.before({
        let store = store.clone();
        move |call| {
            let Call::Sync(sync) = call else {
                panic!("expected sync")
            };
            assert_eq!(sync.uses, [alice()]);
            use_change(&store, "alice", Change::Clear);
            Ok(())
        }
    });
    assert!(sender.step().unwrap());
    assert!(index.contains(ITEM, "alice"));
    assert_eq!(state(&store), (5, 4, true, 1));
    while sender.step().unwrap() {}
    assert_order(&index, &[(COMPUTER, 4, "sync"), (COMPUTER, 5, "sync")]);
    assert!(!index.contains(ITEM, "alice"));
    assert_eq!(state(&store), (5, 5, false, 0));
}

#[test]
fn delayed_approval_cannot_override_newer_clear_and_revisions_are_per_computer() {
    let f = Fixture::new("computer-floor");
    let store = f.open();
    install(&store);
    store
        .write(|tx| {
            tx.execute("UPDATE catalog_generation SET use_rev=898", [])?;
            Ok(())
        })
        .unwrap();
    let index = Index::default();
    let mut source = Sender::new(&store, &index, COMPUTER);
    use_change(&store, "alice", Change::Set);
    use_change(&store, "alice", Change::Clear);
    assert!(source.step().unwrap());
    assert!(source.step().unwrap());
    let calls = assert_order(&index, &[(COMPUTER, 899, "set"), (COMPUTER, 900, "clear")]);
    index.deliver(&calls[0]);
    assert!(!index.contains(ITEM, "alice"));

    let destination = Fixture::new("destination");
    let store = destination.open();
    install(&store);
    store
        .write(|tx| {
            tx.execute("UPDATE catalog_generation SET use_rev=39", [])?;
            Ok(())
        })
        .unwrap();
    use_change(&store, "alice", Change::Set);
    assert!(Sender::new(&store, &index, "destination").step().unwrap());
    assert_order(&index, &[("destination", 40, "set")]);
    assert!(index.contains(ITEM, "alice"));
    while source.step().unwrap() {}
    assert_order(&index, &[(COMPUTER, 900, "sync")]);
    assert!(
        index.contains(ITEM, "alice"),
        "source sync must leave the destination alone"
    );
}

#[test]
fn startup_worker_runs_sync_off_thread_and_enforces_single_sender() {
    let f = Fixture::new("startup");
    let store = f.open();
    let index = Arc::new(Index::default());
    let (arrived, wait_for_sync) = mpsc::channel();
    let (allow, resume_sync) = mpsc::channel();
    index.before(move |call| {
        arrived.send(identity(call).1).unwrap();
        resume_sync.recv_timeout(Duration::from_secs(5)).unwrap();
        Ok(())
    });
    let worker = Worker::start(store.clone(), index.clone(), COMPUTER.into()).unwrap();
    assert_eq!(
        wait_for_sync.recv_timeout(Duration::from_secs(5)).unwrap(),
        0
    );
    assert!(Worker::start(store.clone(), index.clone(), COMPUTER.into()).is_err());
    allow.send(()).unwrap();
    drop(worker);
    assert_order(&index, &[(COMPUTER, 0, "sync")]);
    assert!(!store.catalog_use_sender.load(Ordering::Acquire));
}
