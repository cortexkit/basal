//! What preparing a call reads once per activation, and what it reads again
//! for each call.
use super::*;
use crate::run_driver::{Activation, Issued};
use rusqlite::functions::FunctionFlags;
use rusqlite::types::Value as SqlValue;
use std::sync::atomic::AtomicUsize;

/// How often the store handed out a run's script, its manifest and a policy of
/// its version, since [`Reads::of`].
#[derive(Default)]
struct Reads {
    script: AtomicUsize,
    manifest: AtomicUsize,
    policies: AtomicUsize,
}

impl Reads {
    /// Puts views in front of the two tables that pass each value through a
    /// counting function. Unlike a look at the statements that SQLite compiles,
    /// this also counts a kept statement each time it runs.
    fn of(rt: &Runtime) -> Arc<Self> {
        let reads = Arc::new(Self::default());
        let meter = reads.clone();
        rt.store()
            .with_writer_for_test(|conn| {
                let flags = FunctionFlags::SQLITE_UTF8;
                conn.create_scalar_function("counted", 2, flags, move |row| {
                    let read = match row.get::<String>(0)?.as_str() {
                        "script" => &meter.script,
                        "manifest" => &meter.manifest,
                        _ => &meter.policies,
                    };
                    read.fetch_add(1, Ordering::SeqCst);
                    row.get::<SqlValue>(1)
                })?;
                conn.execute_batch(
                    "CREATE TEMP VIEW run_snapshots AS
                         SELECT snapshot_id,flow_id,flow_version,code_hash,
                                counted('script',script) AS script,
                                counted('manifest',manifest) AS manifest
                         FROM main.run_snapshots;
                     CREATE TEMP VIEW install_tool_policies AS
                         SELECT flow_id,version,module,op,counted('policy',policy) AS policy
                         FROM main.install_tool_policies;",
                )
            })
            .unwrap();
        reads
    }

    fn taken(&self) -> [usize; 3] {
        [&self.script, &self.manifest, &self.policies].map(|n| n.load(Ordering::SeqCst))
    }
}

/// Issues the calls in order from `position`, and sends those that go out.
fn issue(activation: &Activation, position: u64, calls: &[(CallKind, Value)]) {
    for (position, (kind, args)) in (position..).zip(calls) {
        let call = HostCall {
            position,
            kind: kind.clone(),
            args: JsonText::new(args.to_string()).unwrap(),
        };
        if let Issued::Dispatch(dispatch) = activation.issue(call).unwrap() {
            dispatch.send().unwrap();
        }
    }
}

fn answer(activation: &Activation, position: u64) -> Value {
    let state = activation.state().unwrap();
    let arrival = state.calls[&position].arrival.as_ref().unwrap();
    serde_json::from_str(arrival.value.as_str()).unwrap()
}

fn local_calls() -> [(CallKind, Value); 3] {
    [
        (CallKind::Primitive(Primitive::Now), Value::Null),
        (
            CallKind::Primitive(Primitive::KvSet),
            json!({"key":"x","value":7}),
        ),
        (CallKind::Primitive(Primitive::KvGet), json!({"key":"x"})),
    ]
}

fn remote(op: &str) -> (CallKind, Value) {
    let kind = CallKind::Op {
        module: "test".into(),
        op: op.into(),
    };
    (kind, json!({}))
}

fn query() -> (CallKind, Value) {
    remote("query")
}

#[test]
fn an_activation_reads_its_manifest_and_policies_once_and_never_its_script() {
    let f = Fixture::new(false);
    f.install(
        "prepared",
        1,
        json!({
            "ops":[{"module":"test","op":"query"},{"module":"test","op":"classify"}],
            "model_cost_usd":{"per_run":1.0,"usd":100.0,"window":"1d"},
        }),
    );
    let id = f.admit("prepared", "first");
    let activation = f.rt.fixture_activation(&id).unwrap();
    let reads = Reads::of(&f.rt);

    issue(&activation, 0, &local_calls());
    assert_eq!(reads.taken(), [0, 1, 0], "no local call needs policies");
    assert_eq!(answer(&activation, 2), json!(7));

    issue(&activation, 3, &[query()]);
    let [script, manifest, policies] = reads.taken();
    assert_eq!((script, manifest), (0, 1), "the first remote call");
    assert!(policies > 0);
    assert_eq!(answer(&activation, 3), json!(7));

    // What is left of the budget is read for each model call: the first one
    // costs 0.9 of the dollar.
    for cost in ["0.9", "0.05"] {
        let value = JsonText::new(format!("{{\"cost_usd\":{cost}}}")).unwrap();
        let mut replies = f.host.replies.lock().unwrap();
        replies.push_back(HostOutcome::fulfilled(value));
    }
    issue(&activation, 4, &[remote("classify"), remote("classify")]);
    let ceilings: Vec<Value> = f.host.sent.lock().unwrap()[1..]
        .iter()
        .map(|sent| {
            serde_json::from_str::<Value>(sent.args.as_str()).unwrap()["max_cost_usd"].clone()
        })
        .collect();
    assert_eq!(ceilings, [json!(1.0), json!(0.1)]);

    issue(&activation, 6, &[query(), query()]);
    issue(&activation, 8, &local_calls());
    assert_eq!(reads.taken(), [0, 1, policies]);

    // A statement that is kept and run again counts as another read.
    for _ in 0..2 {
        f.rt.store()
            .read(|c| {
                let mut kept = c.prepare_cached("SELECT manifest FROM run_snapshots")?;
                Ok(kept.query_row([], |r| r.get::<_, String>(0))?)
            })
            .unwrap();
    }
    assert_eq!(reads.taken(), [0, 3, policies]);
}

#[test]
fn switching_a_flow_off_and_revoking_it_count_from_the_next_call() {
    let f = Fixture::new(false);
    f.install("prepared", 1, json!({}));
    let id = f.admit("prepared", "first");
    let activation = f.rt.fixture_activation(&id).unwrap();
    let switch = |sql: &str| {
        f.rt.store()
            .write(|tx| {
                assert_eq!(tx.execute(sql, [])?, 1);
                Ok(())
            })
            .unwrap();
    };
    issue(&activation, 0, &[query()]);
    assert_eq!(f.host.sent.lock().unwrap().len(), 1);

    switch(
        "UPDATE flows SET state='disabled',disabled_by='operator',disabled_at=1
         WHERE flow_id='prepared'",
    );
    issue(&activation, 1, &[query()]);
    assert_eq!(
        answer(&activation, 1)["code"],
        crate::authorize::codes::FLOW_DISABLED
    );
    switch(
        "UPDATE flows SET state='enabled',disabled_by=NULL,disabled_at=NULL
         WHERE flow_id='prepared'",
    );
    issue(&activation, 2, &[query()]);
    assert_eq!(f.host.sent.lock().unwrap().len(), 2);

    f.rt.store()
        .write(|tx| {
            crate::install::revoke(tx, "prepared", 1, "test", 1)?;
            Ok(())
        })
        .unwrap();
    issue(&activation, 3, &[query()]);
    assert_eq!(answer(&activation, 3)["code"], "version_revoked");
    assert_eq!(f.host.sent.lock().unwrap().len(), 2);
    // Such a refusal ends the run, so it can't issue another call.
    let (kind, _) = query();
    let next = activation.issue(HostCall {
        position: 4,
        kind,
        args: JsonText::null(),
    });
    assert!(
        matches!(&next, Err(CoreError::Worker(error)) if error.starts_with("version_revoked:"))
    );
}

#[test]
fn a_call_learns_whether_its_run_has_ended() {
    let f = Fixture::new(false);
    f.install("prepared", 1, json!({}));
    let id = f.admit("prepared", "first");
    let ended = |id: &str| f.rt.store().read(|c| crate::run_readers::ended(c, id));
    assert_eq!(ended(&id), Ok(false));
    f.rt.fixture_finish(&id, RunState::Cancelled, None, None)
        .unwrap();
    assert_eq!(ended(&id), Ok(true));
    assert_eq!(
        ended("unknown"),
        Err(CoreError::NoSuchRun("unknown".into()))
    );
}
