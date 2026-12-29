use super::{test_support::Call, *};
use crate::test_support::wait_until;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, VecDeque},
    path::PathBuf,
    sync::{Mutex, mpsc},
    thread,
};

const PACKAGE: &str = "example--flow";
const ITEM: &str = "@example/flow";
const COMPUTER: &str = "source";

#[derive(Default)]
struct Peer {
    residence: BTreeMap<String, String>,
    incarnations: BTreeMap<String, String>,
    entries: BTreeMap<(String, User), String>,
    replies: BTreeMap<String, UseReply>,
}

impl Peer {
    fn apply(&mut self, call: &Call) -> Result<UseReply, WireError> {
        let (key, users, uses) = match call {
            Call::Set(request) | Call::Clear(request) => (
                &request.request_key,
                std::slice::from_ref(&request.report.user),
                std::slice::from_ref(&request.report),
            ),
            Call::Sync(request) => (&request.request_key, &request.users[..], &request.uses[..]),
        };
        if let Some(reply) = self.replies.get(key) {
            return Ok(reply.clone());
        }
        if users.iter().any(|User::Agent { id }| {
            self.residence.get(id).map(String::as_str) != Some(identity(call).0)
        }) {
            return Err(refusal("use_user_not_resident"));
        }
        if !matches!(call, Call::Clear(_))
            && uses.iter().any(|entry| {
                self.incarnations
                    .get(&entry.package.package)
                    .is_some_and(|current| current != &entry.package.incarnation)
            })
        {
            return Err(refusal("use_stale"));
        }
        match call {
            Call::Set(request) | Call::Clear(request) => {
                let key = (
                    request.report.package.package.clone(),
                    request.report.user.clone(),
                );
                if matches!(call, Call::Set(_)) {
                    self.entries
                        .insert(key, request.report.package.incarnation.clone());
                } else if self.entries.get(&key) == Some(&request.report.package.incarnation) {
                    self.entries.remove(&key);
                }
            }
            Call::Sync(request) => {
                self.entries.retain(|(package, user), incarnation| {
                    !request.users.contains(user)
                        || !request.seen.iter().any(|seen| {
                            &seen.package == package && &seen.incarnation == incarnation
                        })
                });
                for entry in &request.uses {
                    self.entries.insert(
                        (entry.package.package.clone(), entry.user.clone()),
                        entry.package.incarnation.clone(),
                    );
                }
            }
        }
        let reply = UseReply {
            generation: 1,
            incarnation: "fixture-incarnation".into(),
            noop: false,
        };
        self.replies.insert(key.clone(), reply.clone());
        Ok(reply)
    }
}

fn refusal(code: &str) -> WireError {
    WireError::Refused {
        code: code.into(),
        message: "fixture refusal".into(),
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
    peer: Mutex<Peer>,
    calls: Mutex<Vec<Call>>,
    before_delivery: Mutex<Option<Hook>>,
}

impl Index {
    fn receive(&self, call: &Call) -> Result<UseReply, WireError> {
        let hook = self.before_delivery.lock().unwrap().take();
        if let Some(hook) = hook {
            hook(call)?;
        }
        self.deliver(call)
    }

    fn deliver(&self, call: &Call) -> Result<UseReply, WireError> {
        self.peer.lock().unwrap().apply(call)
    }

    pub(crate) fn reside(&self, computer: &str, agent: &str) {
        self.peer
            .lock()
            .unwrap()
            .residence
            .insert(agent.into(), computer.into());
    }

    pub(crate) fn take_calls(&self) -> Vec<Call> {
        std::mem::take(&mut *self.calls.lock().unwrap())
    }

    pub(crate) fn contains(&self, package: &str, agent: &str) -> bool {
        let key = (package.into(), User::Agent { id: agent.into() });
        self.peer.lock().unwrap().entries.contains_key(&key)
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
    fn resident_agents(&self, computer: &str) -> Result<BTreeSet<String>, WireError> {
        Ok(self
            .peer
            .lock()
            .unwrap()
            .residence
            .iter()
            .filter(|&(_, location)| location == computer)
            .map(|(agent, _)| agent.clone())
            .collect())
    }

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

fn local_index() -> Index {
    let index = Index::default();
    for agent in ["alice", "bob", "off", "intent"] {
        index.reside(COMPUTER, agent);
    }
    index
}

#[test]
fn queued_revisions_are_sent_in_order_across_reopen() {
    let f = Fixture::new("order");
    let store = f.open();
    install(&store);
    let index = local_index();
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
    // Alice's set is superseded by her clear, and Bob's set by the clear
    // queued while Alice's call is in flight, so neither set is sent.
    assert!(sender.step().unwrap());
    assert_eq!(state(&store), (4, 0, false, 2));
    drop(store);

    let store = f.open();
    index.drain(&store, COMPUTER);
    assert_order(
        &index,
        &[
            (COMPUTER, 2, "clear"),
            (COMPUTER, 4, "clear"),
            (COMPUTER, 4, "sync"),
        ],
    );
    assert_eq!(state(&store), (4, 4, false, 0));
}

/// The calls the sender made, without the final inventory sync.
fn mutations(index: &Index) -> Vec<(i64, &'static str)> {
    index
        .take_calls()
        .iter()
        .map(identity)
        .filter(|(_, _, call)| *call != "sync")
        .map(|(_, rev, call)| (rev, call))
        .collect()
}

#[test]
fn alternating_changes_to_one_copy_send_only_its_newest_call() {
    let f = Fixture::new("one-copy-churn");
    let store = f.open();
    install(&store);
    let index = local_index();
    let mut sender = Sender::new(&store, &index, COMPUTER);
    for round in 0..9 {
        let change = if round % 2 == 0 {
            Change::Set
        } else {
            Change::Clear
        };
        use_change(&store, "alice", change);
    }
    assert_eq!(state(&store), (9, 0, false, 9));
    assert!(sender.step().unwrap());
    assert_order(&index, &[(COMPUTER, 9, "set")]);
    assert_eq!(state(&store), (9, 0, false, 0));
    assert!(index.contains(ITEM, "alice"));
    while sender.step().unwrap() {}
    assert_order(&index, &[(COMPUTER, 9, "sync")]);
    assert!(index.contains(ITEM, "alice"));
}

#[test]
fn coalescing_keeps_copies_independent_and_in_revision_order() {
    let f = Fixture::new("two-copies");
    let store = f.open();
    install(&store);
    let index = local_index();
    let mut sender = Sender::new(&store, &index, COMPUTER);
    use_change(&store, "alice", Change::Set);
    use_change(&store, "bob", Change::Set);
    use_change(&store, "alice", Change::Clear);
    use_change(&store, "alice", Change::Set);
    use_change(&store, "bob", Change::Clear);
    assert!(sender.step().unwrap());
    assert_eq!(state(&store), (5, 0, false, 1));
    assert!(sender.step().unwrap());
    assert_eq!(state(&store), (5, 0, false, 0));
    assert_eq!(mutations(&index), [(4, "set"), (5, "clear")]);
    assert!(index.contains(ITEM, "alice"));
    assert!(!index.contains(ITEM, "bob"));
}

#[test]
fn calls_queued_while_a_copy_is_in_flight_follow_it_coalesced() {
    let f = Fixture::new("in-flight-copy");
    let store = f.open();
    install(&store);
    let index = local_index();
    let mut sender = Sender::new(&store, &index, COMPUTER);
    use_change(&store, "alice", Change::Set);
    index.before({
        let store = store.clone();
        move |call| {
            assert_eq!(identity(call), (COMPUTER, 1, "set"));
            use_change(&store, "alice", Change::Clear);
            use_change(&store, "alice", Change::Set);
            use_change(&store, "alice", Change::Clear);
            Ok(())
        }
    });
    // The in-flight set completes as before. Its three successors leave no
    // revision gap, so the sender does not mistake them for a refresh request.
    assert!(sender.step().unwrap());
    assert_eq!(state(&store), (4, 0, false, 3));
    assert!(index.contains(ITEM, "alice"));
    assert!(sender.step().unwrap());
    assert_eq!(state(&store), (4, 0, false, 0));
    assert_order(&index, &[(COMPUTER, 1, "set"), (COMPUTER, 4, "clear")]);
    assert!(!index.contains(ITEM, "alice"));
    while sender.step().unwrap() {}
    assert_order(&index, &[(COMPUTER, 4, "sync")]);
}

#[test]
fn restart_collapses_a_churned_backlog_to_each_copys_newest_call() {
    const COPIES: usize = 74;
    const ROUNDS: usize = 170;
    let f = Fixture::new("backlog");
    let store = f.open();
    install(&store);
    let index = local_index();
    let agents: Vec<String> = (0..COPIES).map(|copy| format!("agent-{copy:02}")).collect();
    for agent in &agents {
        index.reside(COMPUTER, agent);
    }
    // Queue the churn in one transaction. The last round touches the copies in
    // reverse order, so revision order differs from copy order.
    let mut newest = BTreeMap::new();
    store
        .write(|tx| {
            for round in 0..=ROUNDS {
                for copy in 0..COPIES {
                    let copy = if round == ROUNDS {
                        COPIES - 1 - copy
                    } else {
                        copy
                    };
                    let (change, call) = if (round + copy) % 2 == 0 {
                        (Change::Set, "set")
                    } else {
                        (Change::Clear, "clear")
                    };
                    let agent = &agents[copy];
                    let rev = append(tx, change, agent, PACKAGE, agent)?;
                    newest.insert(agent.clone(), (rev, call));
                }
            }
            Ok(())
        })
        .unwrap();
    let queued = (COPIES * (ROUNDS + 1)) as i64;
    assert_eq!(state(&store), (queued, 0, false, queued));
    drop(store);

    let store = f.open();
    let mut sender = Sender::new(&store, &index, COMPUTER);
    let started = Instant::now();
    assert!(sender.step().unwrap());
    eprintln!(
        "first claim over {queued} queued calls took {:?}",
        started.elapsed()
    );
    assert_eq!(state(&store), (queued, 0, false, COPIES as i64 - 1));
    while state(&store).3 > 0 {
        assert!(sender.step().unwrap());
        assert!(!state(&store).2, "a coalesced row must not force a sync");
    }
    let mut expected: Vec<_> = newest.values().copied().collect();
    expected.sort();
    assert_eq!(mutations(&index), expected);
    for (copy, agent) in agents.iter().enumerate() {
        assert_eq!(index.contains(ITEM, agent), copy % 2 == 0, "{agent}");
    }
}

#[test]
fn a_repeated_revision_after_exchange_has_a_new_request_key() {
    let index = local_index();
    let mut keys = std::collections::BTreeSet::new();
    for (name, nonce) in [("original", 1), ("restored", 2), ("undone", 3)] {
        let f = Fixture::new(name);
        let store = f.open();
        install(&store);
        use_change(&store, "alice", Change::Set);
        let mut sender = Sender::new(&store, &index, COMPUTER);
        sender.nonce = [nonce; 16];
        let (change, request) = sender.claim().unwrap().unwrap();
        assert_eq!(change, Change::Set);
        assert_eq!(request.use_rev, 1);
        assert!(keys.insert(request.request_key), "reused key after {name}");
    }
}

#[test]
fn restart_after_claim_recovers_without_resending() {
    let f = Fixture::new("claim-crash");
    let store = f.open();
    install(&store);
    let index = local_index();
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
fn a_committed_set_with_a_lost_reply_is_not_applied_twice() {
    let f = Fixture::new("lost-set");
    let store = f.open();
    install(&store);
    let index = Arc::new(local_index());
    let mut sender = Sender::new(&store, index.as_ref(), COMPUTER);
    use_change(&store, "alice", Change::Set);
    index.before({
        let store = store.clone();
        let index = index.clone();
        move |call| {
            index.deliver(call).unwrap();
            use_change(&store, "alice", Change::Clear);
            Err(WireError::TimedOut(LOST.into()))
        }
    });
    assert!(sender.step().unwrap());
    assert_eq!(state(&store), (2, 0, true, 1));
    while sender.step().unwrap() {}
    let calls = assert_order(&index, &[(COMPUTER, 1, "set"), (COMPUTER, 2, "sync")]);
    assert!(matches!(&calls[1], Call::Sync(sync) if sync.uses.is_empty()));
    index.deliver(&calls[0]).unwrap();
    assert!(!index.contains(ITEM, "alice"));
    assert_eq!(state(&store), (2, 2, false, 0));
}

#[test]
fn delayed_repair_clears_a_set_that_first_arrives_after_the_empty_sync() {
    let f = Fixture::new("late-first-delivery");
    let store = f.open();
    install(&store);
    let index = local_index();
    let mut sender = Sender::new(&store, &index, COMPUTER);
    use_change(&store, "alice", Change::Set);
    index.before(|_| Err(WireError::TimedOut(LOST.into())));
    assert!(sender.step().unwrap());
    use_change(&store, "alice", Change::Clear);
    assert!(sender.step().unwrap());
    let calls = assert_order(&index, &[(COMPUTER, 1, "set"), (COMPUTER, 2, "sync")]);
    let Call::Sync(empty) = &calls[1] else {
        panic!("expected sync")
    };
    assert!(empty.uses.is_empty());
    index.deliver(&calls[0]).unwrap();
    assert!(index.contains(ITEM, "alice"));

    let follow_up = Instant::now() + REPAIR_DELAY;
    assert!(!sender.step().unwrap());
    assert!(sender.step_at(follow_up).unwrap());
    let repair = assert_order(&index, &[(COMPUTER, 2, "sync")]);
    let Call::Sync(repair) = &repair[0] else {
        panic!("expected sync")
    };
    assert_eq!(repair.seen, [alice().package]);
    assert!(repair.uses.is_empty());
    assert_ne!(repair.request_key, empty.request_key);
    assert!(!index.contains(ITEM, "alice"));
    assert!(!sender.step_at(follow_up).unwrap());
}

#[test]
fn lost_clear_and_failed_sync_are_reconciled_without_replaying_clear() {
    let f = Fixture::new("lost-clear");
    let store = f.open();
    install(&store);
    let index = local_index();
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
    let calls = assert_order(
        &index,
        &[
            (COMPUTER, 2, "clear"),
            (COMPUTER, 2, "sync"),
            (COMPUTER, 2, "sync"),
        ],
    );
    assert_eq!(
        calls[1], calls[2],
        "retry must keep its request key and body"
    );
    assert!(!index.contains(ITEM, "alice"));
}

#[test]
fn old_snapshot_cannot_consume_a_removal_committed_during_sync() {
    let f = Fixture::new("snapshot-race");
    let store = f.open();
    install(&store);
    let index = local_index();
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
fn unanswered_sync_retries_the_same_snapshot_before_newer_inventory() {
    let f = Fixture::new("unanswered-sync");
    let store = f.open();
    install(&store);
    let index = local_index();
    let mut sender = Sender::new(&store, &index, COMPUTER);
    use_change(&store, "alice", Change::Set);
    store.write(request_sync).unwrap();
    index.before({
        let store = store.clone();
        move |_| {
            use_change(&store, "alice", Change::Clear);
            Err(WireError::TimedOut(LOST.into()))
        }
    });
    assert!(sender.step().is_err());
    while sender.step().unwrap() {}
    let calls = assert_order(
        &index,
        &[
            (COMPUTER, 2, "sync"),
            (COMPUTER, 2, "sync"),
            (COMPUTER, 3, "sync"),
        ],
    );
    assert_eq!(calls[0], calls[1]);
    index.deliver(&calls[0]).unwrap();
    assert!(!index.contains(ITEM, "alice"));
}

#[test]
fn residence_move_keeps_the_destination_set_after_a_higher_revision_source_clear() {
    let f = Fixture::new("computer-floor");
    let store = f.open();
    install(&store);
    store
        .write(|tx| {
            tx.execute("UPDATE catalog_generation SET use_rev=898", [])?;
            Ok(())
        })
        .unwrap();
    let index = local_index();
    let mut source = Sender::new(&store, &index, COMPUTER);
    // Send each change before queueing the next, so the clear does not
    // supersede the set while both are queued.
    use_change(&store, "alice", Change::Set);
    assert!(source.step().unwrap());
    use_change(&store, "alice", Change::Clear);
    assert!(source.step().unwrap());
    let old = assert_order(&index, &[(COMPUTER, 899, "set"), (COMPUTER, 900, "clear")]);
    assert!(!index.contains(ITEM, "alice"));

    let destination = Fixture::new("destination");
    index.reside("destination", "alice");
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
    let Call::Clear(late) = &old[1] else {
        panic!("expected source clear")
    };
    let mut late = late.clone();
    late.request_key = "not-seen-before".into();
    assert_eq!(
        index.use_clear(&late).unwrap_err().refusal_code(),
        Some("use_user_not_resident")
    );
    assert_order(&index, &[(COMPUTER, 900, "clear")]);
    while source.step().unwrap() {}
    let calls = assert_order(&index, &[(COMPUTER, 900, "sync")]);
    assert!(matches!(&calls[0], Call::Sync(sync) if !sync.users.contains(&alice().user)));
    assert!(
        index.contains(ITEM, "alice"),
        "source sync must leave the destination alone"
    );
}

#[test]
fn stale_mutation_and_wrong_residence_sync_are_not_retried() {
    let f = Fixture::new("final-refusals");
    let store = f.open();
    install(&store);
    let index = local_index();
    index
        .peer
        .lock()
        .unwrap()
        .incarnations
        .insert(ITEM.into(), "new".into());
    let mut sender = Sender::new(&store, &index, COMPUTER);
    use_change(&store, "alice", Change::Set);
    assert!(sender.step().unwrap());
    assert_eq!(state(&store), (1, 0, false, 0));

    index.before(|_| Err(refusal("use_user_not_resident")));
    assert!(sender.step().unwrap());
    assert!(!sender.step_at(Instant::now() + REPAIR_DELAY).unwrap());
    assert_order(&index, &[(COMPUTER, 1, "set"), (COMPUTER, 1, "sync")]);
    assert!(!index.contains(ITEM, "alice"));
}

#[test]
fn split_syncs_do_not_omit_uses_for_the_package_and_users_they_cover() {
    let package = |name: &str| PackageIncarnation {
        package: name.into(),
        incarnation: "first".into(),
    };
    let users: Vec<_> = (0..257)
        .map(|id| User::Agent {
            id: format!("agent{id:03}"),
        })
        .collect();
    let seen = vec![package("@example/first"), package("@example/second")];
    let mut uses: Vec<_> = users
        .iter()
        .map(|user| Use {
            package: seen[0].clone(),
            user: user.clone(),
        })
        .collect();
    uses.push(Use {
        package: seen[1].clone(),
        user: users[256].clone(),
    });
    let snapshot = UseSync {
        owner: Owner::Basal,
        computer_id: COMPUTER.into(),
        use_rev: 1,
        request_key: String::new(),
        seen,
        users,
        uses: uses.clone(),
    };
    let batches = snapshot.batches();
    assert_eq!(batches.len(), 4);
    assert!(
        batches
            .iter()
            .all(|batch| batch.uses.len() <= UseSync::MAX_USES)
    );
    assert_eq!(
        batches
            .into_iter()
            .flat_map(|batch| batch.uses)
            .collect::<Vec<_>>(),
        uses
    );
}

type ScriptedCall = (&'static str, &'static str, Value, Result<Value, WireError>);

struct Routes(Mutex<VecDeque<ScriptedCall>>);

impl Transport for Routes {
    fn catalog(&self) -> Result<Value, WireError> {
        panic!("use-index calls do not read the daemon catalog")
    }

    fn management(&self, _: &str, _: &str, _: Value) -> Result<Value, WireError> {
        panic!("use-index calls need a deadline")
    }

    fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
        panic!("use-index calls use the management surface")
    }

    fn management_with_timeout(
        &self,
        module: &str,
        method: &str,
        params: Value,
        deadline: Duration,
    ) -> Result<Value, WireError> {
        let (expected_module, expected_method, expected_params, reply) =
            self.0.lock().unwrap().pop_front().unwrap();
        assert_eq!(
            (module, method, params),
            (expected_module, expected_method, expected_params)
        );
        assert!(deadline < REPAIR_DELAY);
        reply
    }
}

#[test]
fn entorhinal_client_matches_the_served_use_vectors() {
    // Entorhinal catalog-use-v1.1 served cases: write, clear, noop and wrong-residence.
    let id = "agent_0000000000000042";
    let user = json!({"kind":"agent","id":id});
    let single = |key| json!({"incarnation":"initial","owner":"basal","package":"@example/catalog-use","request_key":key,"user":user});
    let sync = |key| json!({"owner":"basal","request_key":key,"seen":[{"incarnation":"initial","package":"@example/catalog-use"}],"users":[user],"uses":[{"incarnation":"initial","package":"@example/catalog-use","user":user}]});
    let mut remote = sync("remote");
    remote["uses"] = json!([]);
    let refused = WireError::RefusedDetails {
        code: "use_user_not_resident".into(),
        message: "some users are not resident on this computer".into(),
        detail: json!({"users":[user]}),
    };
    let reply = |generation, noop| {
        Ok(json!({"generation":generation,"incarnation":"fixture-incarnation","noop":noop}))
    };
    let routes = Arc::new(Routes(Mutex::new(VecDeque::from([
        (
            "entorhinal",
            "catalog.use_set",
            single("set"),
            reply(5, false),
        ),
        (
            "entorhinal",
            "catalog.use_sync",
            sync("sync-noop"),
            reply(5, true),
        ),
        (
            "entorhinal",
            "catalog.use_clear",
            single("clear"),
            reply(7, false),
        ),
        (
            "entorhinal",
            "catalog.use_sync",
            remote,
            Err(refused.clone()),
        ),
    ]))));
    let client = EntorhinalClient(routes.clone());
    let report = Use {
        package: PackageIncarnation {
            package: "@example/catalog-use".into(),
            incarnation: "initial".into(),
        },
        user: User::Agent { id: id.into() },
    };
    let mut request = UseMutation {
        owner: Owner::Basal,
        computer_id: COMPUTER.into(),
        use_rev: 899,
        request_key: "set".into(),
        report: report.clone(),
    };
    assert_eq!(
        client.use_set(&request).unwrap(),
        UseReply {
            generation: 5,
            incarnation: "fixture-incarnation".into(),
            noop: false
        }
    );
    let mut request_sync = UseSync {
        owner: Owner::Basal,
        computer_id: COMPUTER.into(),
        use_rev: 899,
        request_key: "sync-noop".into(),
        seen: vec![report.package.clone()],
        users: vec![report.user.clone()],
        uses: vec![report],
    };
    assert!(client.use_sync(&request_sync).unwrap().noop);
    request.use_rev = 900;
    request.request_key = "clear".into();
    assert_eq!(client.use_clear(&request).unwrap().generation, 7);
    request_sync.request_key = "remote".into();
    request_sync.uses.clear();
    assert_eq!(client.use_sync(&request_sync), Err(refused));
    assert!(routes.0.lock().unwrap().is_empty());
}

#[test]
fn entorhinal_client_reads_only_live_residents_across_agent_list_pages() {
    let agent = |id, computer, state| json!({"agent_id":id,"residence":{"machine_id":computer},"residence_state":state});
    let routes = Arc::new(Routes(Mutex::new(VecDeque::from([
        (
            "prefrontal",
            "agent.list",
            json!({}),
            Ok(
                json!({"agents":[agent("alice", COMPUTER, "live"), agent("away", "destination", "live")],"next_cursor":"second"}),
            ),
        ),
        (
            "prefrontal",
            "agent.list",
            json!({"cursor":"second"}),
            Ok(
                json!({"agents":[agent("bob", COMPUTER, "live"), agent("moving", COMPUTER, "moving")]}),
            ),
        ),
    ]))));
    let client = EntorhinalClient(routes.clone());
    assert_eq!(
        client.resident_agents(COMPUTER).unwrap(),
        BTreeSet::from(["alice".into(), "bob".into()])
    );
    assert!(routes.0.lock().unwrap().is_empty());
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
    let (told, reports) = mpsc::channel();
    let start = || {
        let told = told.clone();
        let panicked = move |why: &str| told.send(why.to_owned()).unwrap();
        Worker::start(store.clone(), index.clone(), COMPUTER.into(), panicked)
    };
    let worker = start().unwrap();
    assert_eq!(
        wait_for_sync.recv_timeout(Duration::from_secs(5)).unwrap(),
        0
    );
    assert!(start().is_err());
    allow.send(()).unwrap();
    drop(worker);
    assert!(reports.try_recv().is_err(), "a stopped sender didn't panic");
    assert_order(&index, &[(COMPUTER, 0, "sync")]);
    assert!(!store.catalog_use_sender.load(Ordering::Acquire));
}

#[test]
fn a_sender_that_panics_is_reported() {
    let f = Fixture::new("panic");
    let store = f.open();
    let index = Arc::new(Index::default());
    index.before(|_| panic!("the reply can't be read"));
    let (told, reports) = mpsc::channel();
    let panicked = move |why: &str| told.send(why.to_owned()).unwrap();
    let worker = Worker::start(store.clone(), index, COMPUTER.into(), panicked).unwrap();
    let why = reports.recv_timeout(Duration::from_secs(30)).unwrap();
    assert!(why.contains("catalog-use"), "{why}");
    assert!(why.contains("the reply can't be read"), "{why}");
    drop(worker);
    assert!(!store.catalog_use_sender.load(Ordering::Acquire));
}

/// The sender on its own thread, with a time that the test moves.
struct Sending {
    store: Arc<Store>,
    index: Arc<Index>,
    skipped_ms: Arc<std::sync::atomic::AtomicU64>,
    _worker: Worker,
}

impl Sending {
    fn start(store: &Arc<Store>, index: Index) -> Self {
        let index = Arc::new(index);
        let stop = Arc::new(AtomicBool::new(false));
        let skipped_ms = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let thread = thread::spawn({
            let (store, index) = (store.clone(), index.clone());
            let (stop, skipped_ms) = (stop.clone(), skipped_ms.clone());
            move || {
                let now =
                    || Instant::now() + Duration::from_millis(skipped_ms.load(Ordering::SeqCst));
                run(
                    Registration(store),
                    index.as_ref(),
                    COMPUTER,
                    &stop,
                    [0; 16],
                    now,
                );
            }
        });
        Self {
            store: store.clone(),
            index,
            skipped_ms,
            _worker: Worker {
                changes: store.overview_changes().clone(),
                stopped: stop,
                thread: Some(thread),
            },
        }
    }

    fn asleep(&self) -> crate::change_bell::Sleeps {
        let changes = self.store.overview_changes();
        changes.catalog_use.wait_asleep_for_test()
    }

    fn pass(&self, time: Duration) {
        self.skipped_ms
            .fetch_add(time.as_millis() as u64, Ordering::SeqCst);
        self.store.overview_changes().catalog_use.nudge();
    }
}

#[test]
fn an_idle_sender_reads_nothing_and_a_commit_wakes_it() {
    let f = Fixture::new("idle");
    let store = f.open();
    install(&store);
    let sending = Sending::start(&store, local_index());
    let sleep = sending.asleep();
    assert_order(&sending.index, &[(COMPUTER, 0, "sync")]);
    assert!(sleep.limit.unwrap() <= REPAIR_DELAY, "one repair is owed");
    sending.pass(REPAIR_DELAY);
    wait_until("a sleep without a timer", || {
        sending.asleep().limit.is_none()
    });
    assert_order(&sending.index, &[(COMPUTER, 0, "sync")]);

    let reads = || {
        (
            store.burst_reads_for_test().0,
            store.write_transactions_for_test(),
        )
    };
    let before = reads();
    for _ in 0..600 {
        sending.pass(Duration::from_secs(1));
        assert_eq!(sending.asleep().limit, None, "nothing is due any more");
    }
    assert_eq!(reads(), before);

    use_change(&store, "alice", Change::Set);
    assert_eq!(sending.asleep().limit, None);
    assert_order(&sending.index, &[(COMPUTER, 1, "set")]);
    assert!(sending.index.contains(ITEM, "alice"));

    // An import only asks for a new inventory.
    store.write(request_sync).unwrap();
    sending.asleep();
    assert_order(&sending.index, &[(COMPUTER, 2, "sync")]);
}

#[test]
fn a_use_committed_while_the_sender_works_is_sent_without_a_timer() {
    let f = Fixture::new("during");
    let store = f.open();
    install(&store);
    let index = local_index();
    let during = store.clone();
    index.before(move |_| {
        use_change(&during, "alice", Change::Set);
        Ok(())
    });
    let sending = Sending::start(&store, index);
    sending.asleep();
    let calls = sending.index.take_calls();
    assert_eq!(calls.first().map(identity), Some((COMPUTER, 0, "sync")));
    assert!(calls.len() > 1, "the new use must not wait: {calls:?}");
    assert!(sending.index.contains(ITEM, "alice"));
}

#[test]
fn dropping_the_worker_ends_an_unlimited_sleep() {
    let f = Fixture::new("stop");
    let store = f.open();
    let sending = Sending::start(&store, Index::default());
    sending.asleep();
    sending.pass(REPAIR_DELAY);
    wait_until("a sleep without a timer", || {
        sending.asleep().limit.is_none()
    });
    let (done, joined) = mpsc::channel();
    let dropping = thread::spawn(move || {
        drop(sending);
        done.send(()).unwrap();
    });
    joined
        .recv_timeout(Duration::from_secs(30))
        .expect("nothing but the stop can end this sleep");
    dropping.join().unwrap();
}
