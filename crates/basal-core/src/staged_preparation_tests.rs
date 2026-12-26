//! What preparing a call reads once per activation, and what it reads again
//! for each call.
use super::*;
use crate::run_driver::{Activation, Issued};
use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
use std::sync::atomic::AtomicUsize;

/// Statements that read a run's script, its manifest and the policies of its
/// version, counted when SQLite compiles them.
#[derive(Default)]
struct Reads {
    script: AtomicUsize,
    manifest: AtomicUsize,
    policies: AtomicUsize,
}

impl Reads {
    fn of(rt: &Runtime) -> Arc<Self> {
        let reads = Arc::new(Self::default());
        let meter = reads.clone();
        rt.store()
            .with_writer_for_test(|conn| {
                conn.authorizer(Some(move |ctx: AuthContext<'_>| {
                    if let AuthAction::Read {
                        table_name,
                        column_name,
                        ..
                    } = ctx.action
                    {
                        let read = match (table_name, column_name) {
                            ("run_snapshots", "script") => Some(&meter.script),
                            ("run_snapshots", "manifest") => Some(&meter.manifest),
                            ("install_tool_policies", "policy") => Some(&meter.policies),
                            _ => None,
                        };
                        if let Some(read) = read {
                            read.fetch_add(1, Ordering::SeqCst);
                        }
                    }
                    Authorization::Allow
                }))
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

fn query() -> (CallKind, Value) {
    let kind = CallKind::Op {
        module: "test".into(),
        op: "query".into(),
    };
    (kind, json!({}))
}

#[test]
fn an_activation_reads_its_manifest_and_policies_once_and_never_its_script() {
    let f = Fixture::new(false);
    f.install("prepared", 1, json!({}));
    let id = f.admit("prepared", "first");
    let activation = f.rt.fixture_activation(&id).unwrap();
    let reads = Reads::of(&f.rt);

    issue(&activation, 0, &local_calls());
    let [script, manifest, policies] = reads.taken();
    assert_eq!((script, policies), (0, 0), "no local call needs them");
    assert!(manifest > 0);
    assert_eq!(answer(&activation, 2), json!(7));

    issue(&activation, 3, &local_calls());
    issue(&activation, 6, &[query()]);
    let [script, manifest_now, policies] = reads.taken();
    assert_eq!((script, manifest_now), (0, manifest));
    assert!(policies > 0);
    assert_eq!(answer(&activation, 6), json!(7));

    issue(&activation, 7, &[query(), query()]);
    issue(&activation, 9, &local_calls());
    assert_eq!(reads.taken(), [0, manifest, policies]);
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
