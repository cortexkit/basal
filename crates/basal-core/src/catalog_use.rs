//! Catalog use-index requests and the durable queue of local use changes.

use basal_host::transport::WireError;
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeSet,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread::{self, JoinHandle},
    time::Duration,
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
    pub computer_id: String,
    pub use_rev: i64,
    pub request_key: String,
    #[serde(flatten)]
    pub report: Use,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct UseSync {
    pub owner: Owner,
    pub computer_id: String,
    pub use_rev: i64,
    pub request_key: String,
    pub seen: Vec<PackageIncarnation>,
    pub users: Vec<User>,
    pub uses: Vec<Use>,
}

impl UseSync {
    pub const MAX_USES: usize = 256;
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
pub struct UseReply {
    pub generation: u64,
    pub incarnation: String,
    pub noop: bool,
}

pub trait Client: Send + Sync {
    fn use_set(&self, request: &UseMutation) -> Result<UseReply, WireError>;
    fn use_clear(&self, request: &UseMutation) -> Result<UseReply, WireError>;
    fn use_sync(&self, request: &UseSync) -> Result<UseReply, WireError>;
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
    stopped: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl Worker {
    /// Begin delivery and the startup refresh on a background thread. The
    /// client must bound the time it spends waiting for replies.
    pub fn start(
        store: Arc<Store>,
        client: Arc<dyn Client>,
        computer_id: String,
    ) -> crate::Result<Self> {
        if store.catalog_use_sender.swap(true, Ordering::AcqRel) {
            return Err(CoreError::Invalid(
                "catalog use sender is already running".into(),
            ));
        }
        let registration = Registration(store);
        let stopped = Arc::new(AtomicBool::new(false));
        let stop = stopped.clone();
        let thread = thread::Builder::new()
            .name("catalog-use".into())
            .spawn(move || run(registration, client.as_ref(), &computer_id, &stop))
            .map_err(|error| {
                CoreError::Unavailable(format!("starting catalog use sender: {error}"))
            })?;
        Ok(Self {
            stopped,
            thread: Some(thread),
        })
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        self.stopped.store(true, Ordering::Release);
        if let Some(thread) = self.thread.take() {
            thread.thread().unpark();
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

fn run(registration: Registration, client: &dyn Client, computer_id: &str, stop: &AtomicBool) {
    let mut sender = Sender::new(&registration.0, client, computer_id);
    let idle = Duration::from_millis(250);
    let mut delay = idle;
    while !stop.load(Ordering::Acquire) {
        match sender.step() {
            Ok(did_work) => {
                delay = idle;
                if !did_work {
                    thread::park_timeout(idle);
                }
            }
            Err(error) => {
                tracing::debug!(target: "catalog_use", %error, ?delay, "retrying catalog use reconciliation");
                thread::park_timeout(delay);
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
}

impl<'a> Sender<'a> {
    fn new(store: &'a Store, client: &'a dyn Client, computer_id: &'a str) -> Self {
        Self {
            store,
            client,
            computer_id,
            startup_sync: true,
        }
    }

    fn step(&mut self) -> crate::Result<bool> {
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
                // Reconcile rather than sending the mutation again, even if
                // the peer says it refused the request.
                Err(error) => {
                    tracing::debug!(target: "catalog_use", ?error, use_rev = request.use_rev, "reconciling unanswered catalog use mutation")
                }
            }
            return Ok(true);
        }
        if dirty || pending || self.startup_sync {
            // Read the inventory and the revision in the same SQLite snapshot.
            let request = self.store.write(|tx| self.snapshot(tx))?;
            self.client
                .use_sync(&request)
                .map_err(|error| CoreError::Unavailable(format!("catalog use sync: {error:?}")))?;
            self.finish_sync(request.use_rev)?;
            self.startup_sync = false;
            return Ok(true);
        }
        Ok(false)
    }

    fn claim(&self) -> crate::Result<Option<(Change, UseMutation)>> {
        self.store.write(|tx| {
            let Some((rev, package, agent, call)) = tx
                .query_row(
                    "SELECT use_rev,package,agent_id,call FROM catalog_use_calls
                 WHERE (SELECT use_dirty=0 FROM catalog_generation) ORDER BY use_rev LIMIT 1",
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
            let request = UseMutation {
                owner: Owner::Basal,
                computer_id: self.computer_id.into(),
                use_rev: rev,
                request_key: format!("{}:use:{rev}", self.computer_id),
                report: report(tx, &package, agent)?,
            };
            // Remove the claim before sending. If the process stops before
            // recording a reply, the next sender repairs the index by syncing
            // rather than replaying a possibly delivered mutation.
            tx.execute("DELETE FROM catalog_use_calls WHERE use_rev=?1", [rev])?;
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

    fn snapshot(&self, tx: &Transaction<'_>) -> crate::Result<UseSync> {
        let rev: i64 = tx.query_row("SELECT use_rev FROM catalog_generation", [], |r| r.get(0))?;
        let mut uses = Vec::new();
        let mut seen = BTreeSet::new();
        let mut users = BTreeSet::new();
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
            let entry = report(tx, &package, agent)?;
            seen.insert(entry.package.clone());
            users.insert(entry.user.clone());
            uses.push(entry);
        }
        Ok(UseSync {
            owner: Owner::Basal,
            computer_id: self.computer_id.into(),
            use_rev: rev,
            request_key: format!("{}:sync:{rev}", self.computer_id),
            seen: seen.into_iter().collect(),
            users: users.into_iter().collect(),
            uses,
        })
    }

    fn finish_sync(&self, rev: i64) -> crate::Result<()> {
        self.store.write(|tx| {
            tx.execute("DELETE FROM catalog_use_calls WHERE use_rev<=?1", [rev])?;
            tx.execute(
                "UPDATE catalog_generation SET synced_rev=?1,use_dirty=(use_rev<>?1)",
                [rev],
            )?;
            Ok(())
        })
    }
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
            json!({"owner":"basal","computer_id":"source","use_rev":1,"request_key":"set","package":"@example/catalog-use","incarnation":"initial","user":identity})
        );
        assert_eq!(
            to_value(&sync).unwrap(),
            json!({"owner":"basal","computer_id":"source","use_rev":2,"request_key":"sync","seen":[{"package":"@example/catalog-use","incarnation":"initial"}],"users":[identity],"uses":[expected]})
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
