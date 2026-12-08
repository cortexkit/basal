//! Catalog use-index requests and the durable queue of local use changes.

use basal_host::transport::WireError;
use rusqlite::{Transaction, params};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Owner {
    Basal,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum User {
    Agent { id: String },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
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
    pub request_key: String,
    #[serde(flatten)]
    pub report: Use,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct UseSync {
    pub owner: Owner,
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

/// A move-in changes the local inventory even if it queues no use mutation.
pub(crate) fn request_sync(tx: &Transaction<'_>) -> crate::Result<()> {
    tx.execute("UPDATE catalog_generation SET use_dirty=1", [])?;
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
        "UPDATE catalog_generation SET use_rev=use_rev+1,use_dirty=1 RETURNING use_rev",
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
            assert_eq!(state, (2, 0, true));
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
            request_key: "set".into(),
            report: report.clone(),
        };
        let sync = UseSync {
            owner: Owner::Basal,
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
