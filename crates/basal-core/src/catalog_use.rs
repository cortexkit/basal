//! Catalog use-index requests and the durable queue of local use changes.

use basal_host::{
    catalog_consumer,
    transport::{Transport, WireError},
};
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread::JoinHandle,
    time::{Duration, Instant},
};

use crate::{CoreError, Store};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Owner {
    Basal,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum User {
    Agent { id: String },
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
pub struct PackageIncarnation {
    /// The catalog name, not the Basal manifest id.
    pub package: String,
    pub incarnation: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Use {
    #[serde(flatten)]
    pub package: PackageIncarnation,
    pub user: User,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct UseMutation {
    pub owner: Owner,
    #[serde(skip)]
    pub computer_id: String,
    #[serde(skip)]
    pub use_rev: i64,
    pub request_key: String,
    #[serde(flatten)]
    pub report: Use,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct UseSync {
    pub owner: Owner,
    #[serde(skip)]
    pub computer_id: String,
    #[serde(skip)]
    pub use_rev: i64,
    pub request_key: String,
    pub seen: Vec<PackageIncarnation>,
    pub users: Vec<User>,
    pub uses: Vec<Use>,
}

impl UseSync {
    pub const MAX_USES: usize = 256;

    fn batches(self) -> Vec<Self> {
        if self.uses.len() <= Self::MAX_USES {
            return vec![self];
        }
        let mut batches = Vec::new();
        // A batch must include every use for each selected (package, user).
        // Truncating uses while keeping seen and users would delete live rows.
        for package in &self.seen {
            for users in self.users.chunks(Self::MAX_USES) {
                batches.push(Self {
                    owner: self.owner,
                    computer_id: self.computer_id.clone(),
                    use_rev: self.use_rev,
                    request_key: String::new(),
                    seen: vec![package.clone()],
                    users: users.to_vec(),
                    uses: self
                        .uses
                        .iter()
                        .filter(|entry| {
                            &entry.package == package && users.binary_search(&entry.user).is_ok()
                        })
                        .cloned()
                        .collect(),
                });
            }
        }
        batches
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
pub struct UseReply {
    pub generation: u64,
    pub incarnation: String,
    pub noop: bool,
}

pub trait Client: Send + Sync {
    fn resident_agents(&self, computer: &str) -> Result<BTreeSet<String>, WireError>;
    fn use_set(&self, request: &UseMutation) -> Result<UseReply, WireError>;
    fn use_clear(&self, request: &UseMutation) -> Result<UseReply, WireError>;
    fn use_sync(&self, request: &UseSync) -> Result<UseReply, WireError>;
}

const ROUTE_DEADLINE: Duration = Duration::from_secs(5);
const REPAIR_DELAY: Duration = Duration::from_secs(10);

pub struct EntorhinalClient(pub Arc<dyn Transport>);

impl EntorhinalClient {
    fn call(&self, method: &str, request: &impl Serialize) -> Result<UseReply, WireError> {
        let params = serde_json::to_value(request)
            .map_err(|error| WireError::NeverSent(format!("{method}: {error}")))?;
        let reply = self.0.management_with_timeout(
            catalog_consumer::MODULE,
            method,
            params,
            ROUTE_DEADLINE,
        )?;
        serde_json::from_value(reply)
            .map_err(|error| WireError::Unreadable(format!("{method}: {error}")))
    }
}

impl Client for EntorhinalClient {
    fn resident_agents(&self, computer: &str) -> Result<BTreeSet<String>, WireError> {
        catalog_consumer::resident_agents(self.0.as_ref(), computer, ROUTE_DEADLINE)
    }

    fn use_set(&self, request: &UseMutation) -> Result<UseReply, WireError> {
        self.call("catalog.use_set", request)
    }

    fn use_clear(&self, request: &UseMutation) -> Result<UseReply, WireError> {
        self.call("catalog.use_clear", request)
    }

    fn use_sync(&self, request: &UseSync) -> Result<UseReply, WireError> {
        self.call("catalog.use_sync", request)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Change {
    Set,
    Clear,
}

/// Importing an agent requests a refresh even when no copy enters use. Give
/// the refresh its own revision so an in-flight sync cannot clear the request.
pub(crate) fn request_sync(tx: &Transaction<'_>) -> crate::Result<()> {
    tx.execute(
        "UPDATE catalog_generation SET use_rev=use_rev+1,use_dirty=1",
        [],
    )?;
    Ok(())
}

/// Append in the same transaction that changes the local copy's use. The
/// revision survives restarts so different changes can use different request keys.
pub fn append(
    tx: &Transaction<'_>,
    change: Change,
    flow_id: &str,
    package: &str,
    agent: &str,
) -> crate::Result<i64> {
    let rev = tx.query_row(
        "UPDATE catalog_generation SET use_rev=use_rev+1 RETURNING use_rev",
        [],
        |r| r.get::<_, i64>(0),
    )?;
    let call = match change {
        Change::Set => "set",
        Change::Clear => "clear",
    };
    tx.execute(
        "INSERT INTO catalog_use_calls (use_rev,flow_id,package,agent_id,call) VALUES (?1,?2,?3,?4,?5)",
        params![rev, flow_id, package, agent, call],
    )?;
    Ok(rev)
}

/// Owns the sole use-index sender for a store. Dropping it stops the sender
/// once any in-flight call finishes.
pub struct Worker {
    changes: Arc<crate::overview_changes::OverviewChanges>,
    stopped: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl Worker {
    /// Begin delivery and the startup refresh on a background thread. The
    /// client must bound the time it spends waiting for replies. `panicked` is
    /// called if the thread panics, since nothing is delivered from then on.
    pub fn start(
        store: Arc<Store>,
        client: Arc<dyn Client>,
        computer_id: String,
        panicked: impl FnOnce(&str) + Send + 'static,
    ) -> crate::Result<Self> {
        let mut nonce = [0; 16];
        getrandom::fill(&mut nonce).map_err(|error| CoreError::Unavailable(error.to_string()))?;
        if store.catalog_use_sender.swap(true, Ordering::AcqRel) {
            return Err(CoreError::Invalid(
                "catalog use sender is already running".into(),
            ));
        }
        let changes = store.overview_changes().clone();
        let registration = Registration(store);
        let stopped = Arc::new(AtomicBool::new(false));
        let stop = stopped.clone();
        let work = move || {
            run(
                registration,
                client.as_ref(),
                &computer_id,
                &stop,
                nonce,
                Instant::now,
            )
        };
        let thread =
            basal_host::guarded::spawn("catalog-use", panicked, work).map_err(|error| {
                CoreError::Unavailable(format!("starting catalog use sender: {error}"))
            })?;
        Ok(Self {
            changes,
            stopped,
            thread: Some(thread),
        })
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        self.stopped.store(true, Ordering::Release);
        if let Some(thread) = self.thread.take() {
            self.changes.catalog_use.nudge();
            let _ = thread.join();
        }
    }
}

struct Registration(Arc<Store>);

impl Drop for Registration {
    fn drop(&mut self) {
        self.0.catalog_use_sender.store(false, Ordering::Release);
    }
}

fn run(
    registration: Registration,
    client: &dyn Client,
    computer_id: &str,
    stop: &AtomicBool,
    nonce: [u8; 16],
    now: impl Fn() -> Instant,
) {
    let mut sender = Sender::new(&registration.0, client, computer_id);
    sender.nonce = nonce;
    // The previous process may have exited after its immediate repair but
    // before its delayed repair. Repeat the inventory once after startup.
    sender.startup_repair = Some(now() + REPAIR_DELAY);
    let bell = &registration.0.overview_changes().catalog_use;
    let stopped = || stop.load(Ordering::Acquire);
    let first_retry = Duration::from_millis(250);
    let mut delay = first_retry;
    while !stopped() {
        // A change committed after this rings again, and is either seen by
        // this step or ends the sleep after it.
        bell.take();
        match sender.step_at(now()) {
            Ok(true) => delay = first_retry,
            // Nothing is queued: only a commit or a due repair brings work.
            Ok(false) => {
                delay = first_retry;
                let repair = sender.next_repair();
                bell.sleep(
                    || repair.map(|at| at.saturating_duration_since(now())),
                    stopped,
                );
            }
            Err(error) => {
                tracing::debug!(target: "catalog_use", %error, ?delay, "retrying catalog use reconciliation");
                let until = now() + delay;
                bell.sleep_out(|| Some(until.saturating_duration_since(now())), stopped);
                delay = (delay * 2).min(Duration::from_secs(30));
            }
        }
    }
}

struct Sender<'a> {
    store: &'a Store,
    client: &'a dyn Client,
    computer_id: &'a str,
    startup_sync: bool,
    startup_repair: Option<Instant>,
    repairs: BTreeMap<String, (Instant, i64)>,
    sync_in_progress: Option<SyncAttempt>,
    nonce: [u8; 16],
}

enum SyncKind {
    Inventory,
    StartupRepair,
    MutationRepair(String, i64),
}

struct SyncAttempt {
    kind: SyncKind,
    rev: i64,
    batches: VecDeque<UseSync>,
    answered: bool,
}

impl<'a> Sender<'a> {
    fn new(store: &'a Store, client: &'a dyn Client, computer_id: &'a str) -> Self {
        Self {
            store,
            client,
            computer_id,
            startup_sync: true,
            startup_repair: None,
            repairs: BTreeMap::new(),
            sync_in_progress: None,
            nonce: [0; 16],
        }
    }

    #[cfg(test)]
    fn step(&mut self) -> crate::Result<bool> {
        self.step_at(Instant::now())
    }

    fn next_repair(&self) -> Option<Instant> {
        self.repairs
            .values()
            .map(|(at, _)| *at)
            .chain(self.startup_repair)
            .min()
    }

    fn step_at(&mut self, now: Instant) -> crate::Result<bool> {
        if self.sync_in_progress.is_some() {
            return self.resume_sync();
        }
        let (dirty, pending) = self.store.read(|conn| {
            Ok(conn.query_row(
                "SELECT use_dirty,EXISTS(SELECT 1 FROM catalog_use_calls) FROM catalog_generation",
                [],
                |r| Ok((r.get::<_, bool>(0)?, r.get::<_, bool>(1)?)),
            )?)
        })?;
        if !dirty
            && pending
            && let Some((change, request)) = self.claim()?
        {
            let result = match change {
                Change::Set => self.client.use_set(&request),
                Change::Clear => self.client.use_clear(&request),
            };
            match result {
                Ok(_) => self.finish_mutation(request.use_rev)?,
                Err(error) if final_refusal(&error) => self.finish_mutation(request.use_rev)?,
                Err(error) => {
                    // A timed-out call may first reach the peer after the
                    // immediate sync. Residence fences moves, not late arrivals
                    // on this computer, so check the package again after a delay.
                    // A call that lands after both repairs needs the next sync.
                    if error.unknown_reason().is_some() {
                        self.repairs.insert(
                            request.report.package.package,
                            (now + REPAIR_DELAY, request.use_rev),
                        );
                    }
                    tracing::debug!(target: "catalog_use", ?error, use_rev = request.use_rev, "reconciling unanswered catalog use mutation")
                }
            }
            return Ok(true);
        }
        if dirty || pending || self.startup_sync {
            return self.start_sync(SyncKind::Inventory);
        }
        if self.startup_repair.is_some_and(|at| at <= now) {
            return self.start_sync(SyncKind::StartupRepair);
        }
        if let Some((package, (_, rev))) = self.repairs.iter().find(|(_, (at, _))| *at <= now) {
            return self.start_sync(SyncKind::MutationRepair(package.clone(), *rev));
        }
        Ok(false)
    }

    fn claim(&self) -> crate::Result<Option<(Change, UseMutation)>> {
        self.store.write(|tx| {
            // Only the newest queued call for a copy decides its entry in the
            // index; sending older ones just churns the peer. Claim the lowest
            // revision that is still its copy's newest. Every row below it has
            // a newer row for its own copy, so those rows are dropped unsent.
            // Rows above the claim stay queued, which keeps the revision count
            // that finish_mutation compares exact. The grouping sorts the
            // queue once per claim, which stays cheap without an index.
            let Some((rev, package, agent, call)) = tx
                .query_row(
                    "SELECT use_rev,package,agent_id,call FROM catalog_use_calls
                 WHERE (SELECT use_dirty=0 FROM catalog_generation)
                   AND use_rev=(SELECT min(newest) FROM (SELECT max(use_rev) AS newest
                       FROM catalog_use_calls GROUP BY flow_id,package,agent_id))",
                    [],
                    |r| {
                        Ok((
                            r.get::<_, i64>(0)?,
                            r.get::<_, String>(1)?,
                            r.get::<_, String>(2)?,
                            r.get::<_, String>(3)?,
                        ))
                    },
                )
                .optional()?
            else {
                return Ok(None);
            };
            let change = match call.as_str() {
                "set" => Change::Set,
                "clear" => Change::Clear,
                _ => return Err(CoreError::Corrupt("invalid catalog use mutation".into())),
            };
            // Restore and Undo can reuse a revision on the same computer.
            // The claim is deleted before sending. A restart sends an inventory
            // instead of retrying the claim, so each sender can use a fresh nonce.
            let key = serde_json::to_vec(&(self.nonce, self.computer_id, "use", rev))
                .map_err(|error| CoreError::Invalid(error.to_string()))?;
            let request = UseMutation {
                owner: Owner::Basal,
                computer_id: self.computer_id.into(),
                use_rev: rev,
                request_key: catalog_consumer::sha256(key),
                report: report(tx, &package, agent)?,
            };
            // Remove the claim before sending. If the process stops before
            // recording a reply, the next sender repairs the index by syncing
            // rather than replaying a possibly delivered mutation.
            tx.execute("DELETE FROM catalog_use_calls WHERE use_rev<=?1", [rev])?;
            tx.execute("UPDATE catalog_generation SET use_dirty=1", [])?;
            Ok(Some((change, request)))
        })
    }

    fn finish_mutation(&self, rev: i64) -> crate::Result<()> {
        self.store.write(|tx| {
            // Ordinary later mutations occupy consecutive queue revisions.
            // A gap means an agent import requested a refresh while the
            // mutation was in flight, so leave the dirty flag set.
            tx.execute(
                "UPDATE catalog_generation SET use_dirty=0
                 WHERE use_rev-?1=(SELECT count(*) FROM catalog_use_calls WHERE use_rev>?1)",
                [rev],
            )?;
            Ok(())
        })
    }

    fn start_sync(&mut self, kind: SyncKind) -> crate::Result<bool> {
        let (package, purpose) = match &kind {
            SyncKind::Inventory => (None, "inventory".into()),
            SyncKind::StartupRepair => (None, "startup-repair".into()),
            SyncKind::MutationRepair(package, rev) => {
                (Some(package.as_str()), format!("repair:{rev}"))
            }
        };
        // The registry and the use-index routes may block; neither call runs
        // under a store lock. The peer checks residence again when it commits.
        let residents = self
            .client
            .resident_agents(self.computer_id)
            .map_err(sync_error)?;
        let snapshot = self
            .store
            .write(|tx| self.snapshot(tx, &residents, package))?;
        let rev = snapshot.use_rev;
        let mut batches = VecDeque::new();
        for mut request in snapshot.batches() {
            // Delayed checks need a fresh key even if the snapshot did not change.
            let key = serde_json::to_vec(&(self.nonce, self.computer_id, rev, &purpose, &request))
                .map_err(|error| CoreError::Invalid(error.to_string()))?;
            request.request_key = catalog_consumer::sha256(key);
            batches.push_back(request);
        }
        self.sync_in_progress = Some(SyncAttempt {
            kind,
            rev,
            batches,
            answered: true,
        });
        self.resume_sync()
    }

    fn resume_sync(&mut self) -> crate::Result<bool> {
        let Some(attempt) = &mut self.sync_in_progress else {
            return Ok(false);
        };
        // Resolve an unanswered batch with the same body and key before sending
        // newer inventory, or the older request could overwrite the newer one.
        while let Some(request) = attempt.batches.front() {
            match self.client.use_sync(request) {
                Ok(_) => {}
                Err(error) if final_refusal(&error) => {
                    tracing::debug!(target: "catalog_use", ?error, "catalog use snapshot no longer current");
                    attempt.answered = false;
                }
                Err(error) => {
                    if error.refusal_code().is_some() {
                        // The peer answered; a fresh inventory may fix the refusal.
                        self.sync_in_progress = None;
                    }
                    return Err(sync_error(error));
                }
            }
            attempt.batches.pop_front();
        }
        let rev = attempt.rev;
        let answered = attempt.answered;
        match &attempt.kind {
            SyncKind::Inventory => {
                self.finish_sync(rev, answered)?;
                self.startup_sync = false;
            }
            SyncKind::StartupRepair => self.startup_repair = None,
            SyncKind::MutationRepair(package, _) => {
                self.repairs.remove(package);
            }
        }
        self.sync_in_progress = None;
        Ok(true)
    }

    fn snapshot(
        &self,
        tx: &Transaction<'_>,
        residents: &BTreeSet<String>,
        package: Option<&str>,
    ) -> crate::Result<UseSync> {
        let rev: i64 = tx.query_row("SELECT use_rev FROM catalog_generation", [], |r| r.get(0))?;
        let mut uses = Vec::new();
        let mut installed = tx.prepare(
            "SELECT DISTINCT item_id,incarnation FROM catalog_installs
             WHERE installed=1 AND (?1 IS NULL OR item_id=?1) ORDER BY 1,2",
        )?;
        let seen = installed
            .query_map([package], |row| {
                Ok(PackageIncarnation {
                    package: row.get(0)?,
                    incarnation: row.get(1)?,
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let mut stmt = tx.prepare(
            "SELECT c.package,c.agent_id FROM catalog_copies c JOIN flows f
             ON f.flow_id=c.flow_id AND f.package=c.package AND f.owner=c.agent_id
             WHERE c.intent='on' AND c.version=f.approved_version AND f.removed=0
             UNION
             SELECT f.package,f.owner FROM flows f JOIN template_instances t USING(flow_id)
             JOIN catalog_installs i ON i.package=f.package AND i.version=t.current_version
             WHERE f.removed=0 AND t.expiry_notified=0 AND json_type(i.manifest,'$.params')='object'
             ORDER BY 1,2",
        )?;
        let rows = stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?;
        for row in rows {
            let (package, agent) = row?;
            if residents.contains(&agent) {
                let entry = report(tx, &package, agent)?;
                if seen.binary_search(&entry.package).is_ok() {
                    uses.push(entry);
                }
            }
        }
        Ok(UseSync {
            owner: Owner::Basal,
            computer_id: self.computer_id.into(),
            use_rev: rev,
            request_key: String::new(),
            seen,
            users: residents
                .iter()
                .cloned()
                .map(|id| User::Agent { id })
                .collect(),
            uses,
        })
    }

    fn finish_sync(&self, rev: i64, answered: bool) -> crate::Result<()> {
        self.store.write(|tx| {
            tx.execute("DELETE FROM catalog_use_calls WHERE use_rev<=?1", [rev])?;
            tx.execute(
                "UPDATE catalog_generation SET synced_rev=CASE WHEN ?2 THEN ?1 ELSE synced_rev END,
                    use_dirty=(use_rev<>?1)",
                params![rev, answered],
            )?;
            Ok(())
        })
    }
}

fn final_refusal(error: &WireError) -> bool {
    matches!(
        error.refusal_code(),
        Some("use_stale" | "use_user_not_resident")
    )
}

fn sync_error(error: WireError) -> CoreError {
    CoreError::Unavailable(format!("catalog use sync: {error:?}"))
}

fn report(conn: &Connection, package: &str, agent: String) -> crate::Result<Use> {
    let package = conn.query_row(
        "SELECT item_id,incarnation FROM catalog_installs WHERE package=?1
         ORDER BY installed DESC,generation DESC,version DESC LIMIT 1",
        [package],
        |r| {
            Ok(PackageIncarnation {
                package: r.get(0)?,
                incarnation: r.get(1)?,
            })
        },
    )?;
    Ok(Use {
        package,
        user: User::Agent { id: agent },
    })
}

#[cfg(any(test, feature = "test-support"))]
pub mod test_support {
    use super::*;
    use std::{collections::VecDeque, sync::Mutex};

    #[derive(Debug, PartialEq, Eq)]
    pub enum Call {
        Set(UseMutation),
        Clear(UseMutation),
        Sync(UseSync),
    }

    #[derive(Default)]
    pub struct MockClient {
        calls: Mutex<Vec<Call>>,
        replies: Mutex<VecDeque<Result<UseReply, WireError>>>,
    }

    impl MockClient {
        pub fn reply(&self, outcome: Result<UseReply, WireError>) {
            self.replies.lock().unwrap().push_back(outcome);
        }

        pub fn take_calls(&self) -> Vec<Call> {
            std::mem::take(&mut *self.calls.lock().unwrap())
        }

        fn record(&self, call: Call) -> Result<UseReply, WireError> {
            self.calls.lock().unwrap().push(call);
            self.replies
                .lock()
                .unwrap()
                .pop_front()
                .expect("no use-index reply scripted")
        }
    }

    impl Client for MockClient {
        fn resident_agents(&self, _: &str) -> Result<BTreeSet<String>, WireError> {
            Ok(BTreeSet::new())
        }

        fn use_set(&self, request: &UseMutation) -> Result<UseReply, WireError> {
            self.record(Call::Set(request.clone()))
        }

        fn use_clear(&self, request: &UseMutation) -> Result<UseReply, WireError> {
            self.record(Call::Clear(request.clone()))
        }

        fn use_sync(&self, request: &UseSync) -> Result<UseReply, WireError> {
            self.record(Call::Sync(request.clone()))
        }
    }
}

#[cfg(test)]
#[path = "catalog_use_tests.rs"]
pub(crate) mod delivery_tests;

#[cfg(test)]
mod tests {
    use super::{test_support::*, *};
    use serde_json::{json, to_value};

    #[test]
    fn append_commits_use_changes_in_revision_order_and_rolls_back_with_the_copy() {
        let dir = crate::test_support::timestamp_scratch("catalog-use", "append");
        let store =
            crate::Store::open(dir.join("store.db"), crate::Durability::throwaway()).unwrap();
        let failed: crate::Result<()> = store.write(|tx| {
            assert_eq!(append(tx, Change::Set, "copy", "flow", "agent")?, 1);
            Err(crate::CoreError::Invalid("rollback the copy change".into()))
        });
        assert!(failed.is_err());
        store
            .write(|tx| {
                assert_eq!(append(tx, Change::Clear, "copy", "flow", "agent")?, 1);
                assert_eq!(
                    append(tx, Change::Set, "other-copy", "other-flow", "agent")?,
                    2
                );
                Ok(())
            })
            .unwrap();
        store.read(|c| {
            let state: (i64, i64, bool) = c.query_row("SELECT use_rev,synced_rev,use_dirty FROM catalog_generation", [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?;
            assert_eq!(state, (2, 0, false));
            let mut rows = c.prepare("SELECT use_rev,flow_id,package,agent_id,call FROM catalog_use_calls ORDER BY use_rev")?;
            let values = rows.query_map([], |r| Ok((r.get::<_, i64>(0)?,r.get::<_, String>(1)?,r.get::<_, String>(2)?,r.get::<_, String>(3)?,r.get::<_, String>(4)?)))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert_eq!(values, [(1,"copy".into(),"flow".into(),"agent".into(),"clear".into()), (2,"other-copy".into(),"other-flow".into(),"agent".into(),"set".into())]);
            Ok(())
        }).unwrap();
        drop(store);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn client_double_records_typed_mutations_and_preserves_wire_refusals() {
        let client = MockClient::default();
        let pkg = PackageIncarnation {
            package: "@example/catalog-use".into(),
            incarnation: "initial".into(),
        };
        let user = User::Agent {
            id: "agent_0000000000000042".into(),
        };
        let report = Use {
            package: pkg.clone(),
            user: user.clone(),
        };
        let mutation = UseMutation {
            owner: Owner::Basal,
            computer_id: "source".into(),
            use_rev: 1,
            request_key: "set".into(),
            report: report.clone(),
        };
        let sync = UseSync {
            owner: Owner::Basal,
            computer_id: "source".into(),
            use_rev: 2,
            request_key: "sync".into(),
            seen: vec![pkg],
            users: vec![user],
            uses: vec![report],
        };
        let identity = json!({"kind":"agent","id":"agent_0000000000000042"});
        let expected =
            json!({"package":"@example/catalog-use","incarnation":"initial","user":identity});
        assert_eq!(
            to_value(&mutation).unwrap(),
            json!({"owner":"basal","request_key":"set","package":"@example/catalog-use","incarnation":"initial","user":identity})
        );
        assert_eq!(
            to_value(&sync).unwrap(),
            json!({"owner":"basal","request_key":"sync","seen":[{"package":"@example/catalog-use","incarnation":"initial"}],"users":[identity],"uses":[expected]})
        );

        let response = serde_json::from_value(
            json!({"generation":5,"incarnation":"fixture-incarnation","noop":false}),
        )
        .unwrap();
        client.reply(Ok(response));
        assert_eq!(client.use_set(&mutation).unwrap().generation, 5);
        client.reply(Err(WireError::TimedOut("reply lost".into())));
        assert!(matches!(
            client.use_clear(&mutation),
            Err(WireError::TimedOut(_))
        ));
        let stale = WireError::RefusedDetails {
            code: "use_stale".into(),
            message: "some uses name an earlier package incarnation".into(),
            detail: json!({"packages":[{"package":"@example/catalog-use","incarnation":"later"}]}),
        };
        client.reply(Err(stale.clone()));
        assert_eq!(client.use_sync(&sync), Err(stale));
        assert_eq!(
            client.take_calls(),
            [
                Call::Set(mutation.clone()),
                Call::Clear(mutation),
                Call::Sync(sync)
            ]
        );
    }
}
