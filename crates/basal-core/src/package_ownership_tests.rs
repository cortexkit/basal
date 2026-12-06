use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use basal_proto::JsonText;

use super::*;
use crate::run_driver::Gate;
use crate::runtime_authorization_regressions::TestRuntime;
use crate::{Admission, RunState};

const PACKAGE: &str = "mc-docs";
const AGENT: &str = "ALF";
const MAGIC_CONTEXT: PackageReconciler<'_> = PackageReconciler::Module("magic-context");

fn manifest() -> String {
    json!({
        "id": PACKAGE, "version": 1, "purpose": "Test package ownership",
        "explanation": "Exercises concurrent writes to the package and its instance.",
        "trigger": {"schedule": {"interval": "1m"}}
    })
    .to_string()
}

#[test]
fn concurrent_first_registrations_commit_one_owner_and_refuse_the_loser() {
    let fixture = TestRuntime::new();
    let rt = &fixture.rt;
    let text = manifest();
    let text = text.as_str();
    let timeout = Duration::from_secs(10);
    let (winners, losers): (Vec<_>, Vec<_>) = thread::scope(|scope| {
        let (ready, both_reads) = mpsc::channel();
        let mut release = Vec::new();
        let mut calls = Vec::new();
        for caller in [PackageReconciler::Core, MAGIC_CONTEXT] {
            let (start, may_decide) = mpsc::channel();
            release.push(start);
            let ready = ready.clone();
            calls.push(scope.spawn(move || {
                let caller = PackageRegistrar::Reconciler(caller);
                let result = rt.register_package_inner(
                    caller,
                    "return 1;",
                    text,
                    (None, None),
                    None,
                    || {
                        ready.send(()).unwrap();
                        may_decide.recv_timeout(timeout).unwrap();
                    },
                );
                (caller.owner_label(), result)
            }));
        }
        // Let both callers reach the same unowned snapshot before either can write.
        for _ in 0..2 {
            both_reads.recv_timeout(timeout).unwrap();
        }
        for start in release {
            start.send(()).unwrap();
        }
        calls
            .into_iter()
            .map(|call| call.join().unwrap())
            .partition(|(_, result)| result.is_ok())
    });
    let [(winner, Ok(registration))] = winners.as_slice() else {
        panic!(
            "expected exactly one successful registration, got {}",
            winners.len()
        );
    };
    assert!(registration.new);
    assert!(
        matches!(losers.as_slice(), [(_, Err(PackageError::OwnedByOtherModule { owner }))] if owner == winner)
    );
    let stored = rt
        .store()
        .read(|conn| Ok(package_owner(conn, PACKAGE)?))
        .unwrap();
    assert_eq!(stored.as_deref(), Some(winner.as_str()));
}

#[test]
fn core_remove_rechecks_ownership_after_a_module_claims_the_package() {
    let fixture = TestRuntime::new();
    let rt = &fixture.rt;
    rt.recover().unwrap();
    let flow = instance_id(PACKAGE, AGENT);
    let mut active_run = None;
    let result = rt.remove_instance_inner(PackageReconciler::Core, PACKAGE, AGENT, 2, || {
        rt.register_package_as(
            PackageRegistrar::Reconciler(MAGIC_CONTEXT),
            "return 1;",
            &manifest(),
            None,
        )
        .unwrap();
        rt.approve_package_fixture(PACKAGE, 1).unwrap();
        rt.ensure_instance_as(MAGIC_CONTEXT, PACKAGE, 1, AGENT, 1)
            .unwrap();
        rt.set_test_flow_head_ready(&flow, 1, true);
        let Admission::Admitted { run_id } =
            rt.admit_trigger(&flow, "queued", JsonText::null()).unwrap()
        else {
            panic!("expected an admitted instance run");
        };
        active_run = Some(run_id);
    });
    assert!(
        matches!(result, Err(PackageError::OwnedByOtherModule { ref owner }) if owner == "reserved:magic-context"),
        "{result:?}"
    );
    let run_id = active_run.unwrap();
    let live = rt
        .store()
        .read(|conn| {
            assert!(!removed(conn, &flow)?);
            let generation: i64 = conn.query_row(
                "SELECT generation FROM instance_generations WHERE package=?1 AND agent_id=?2",
                [PACKAGE, AGENT],
                |row| row.get(0),
            )?;
            assert_eq!(generation, 1);
            crate::run_store_sql::live(conn, &run_id)
        })
        .unwrap()
        .unwrap();
    assert_eq!(rt.run(&run_id).unwrap().state, RunState::Pending);
    assert!(matches!(rt.check_install_gate(&live).unwrap(), Gate::Open));
}
