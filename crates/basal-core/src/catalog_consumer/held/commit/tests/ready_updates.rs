use super::{finish_local_check::check_flags, ordinary_denials::commit, *};
use crate::catalog_consumer::ActiveReconcile;
use crate::install::InstallError;
use crate::packages::PackageError;
use crate::restore_at_rest::{FinishDecision, FinishOutcome, finish};
use std::collections::BTreeSet;

#[test]
fn ready_updates_keep_wait_through_replacement_reuse_and_relisting() {
    let f = catalog_runtime();
    commit(&f.rt, "backup", vec![root("a", 1)]);
    assert!(
        prepare(f.rt.store(), INPUTS)
            .unwrap()
            .held_flow_ids
            .is_empty()
    );
    let f = f.reopen_serving();
    assert_eq!(
        finish(f.rt.store(), INPUTS.run_id, FinishDecision::NoReview).unwrap(),
        FinishOutcome::Recorded { receipt: None }
    );
    let f = f.reopen_serving();
    let rt = &f.rt;
    let store = rt.store();
    check_flags(store, &[("a", 1, true, true)]);
    // A waiting version's copied display metadata cannot block a ready commit.
    exec(
        store,
        &format!(
            "UPDATE catalog_installs SET manifest='{{}}',
                op_kinds='[{{\"module\":\"{CORE_MODULE}\",\"op\":\"board.read\",\"kind\":\"unknown\"}}]'"
        ),
    );
    commit(rt, "mixed", vec![root("a", 2), root("fresh", 1)]);
    check_flags(
        store,
        &[
            ("a", 1, false, true),
            ("a", 2, true, true),
            ("fresh", 1, true, false),
        ],
    );
    assert!(matches!(
        rt.ensure_catalog_instance(
            PackageReconciler::Core,
            "example--a",
            AGENT,
            1,
            Default::default()
        ),
        Err(PackageError::Install(InstallError::CatalogCheckPending))
    ));
    assert_eq!(
        rt.ensure_catalog_instance(
            PackageReconciler::Core,
            "example--fresh",
            AGENT,
            1,
            Default::default()
        )
        .unwrap()["state"],
        "ensured"
    );

    commit(rt, "successor", vec![root("a", 3)]);
    let sequence = commit(rt, "return", vec![root("a", 1)]);
    check_flags(
        store,
        &[
            ("a", 1, true, true),
            ("a", 2, false, true),
            ("a", 3, false, true),
            ("fresh", 1, true, false),
        ],
    );
    let retained = BTreeSet::from(["example--fresh".into()]);
    let remove_a = |sequence| {
        assert!(matches!(
            rt.reconcile_active_catalog(sequence, &retained, None)
                .unwrap(),
            ActiveReconcile::Complete
        ));
    };
    remove_a(sequence);
    check_flags(
        store,
        &[
            ("a", 1, false, true),
            ("a", 2, false, true),
            ("a", 3, false, true),
            ("fresh", 1, true, false),
        ],
    );
    let sequence = commit(rt, "relist old", vec![root("a", 2)]);
    check_flags(
        store,
        &[
            ("a", 1, false, true),
            ("a", 2, true, true),
            ("a", 3, false, true),
            ("fresh", 1, true, false),
        ],
    );
    remove_a(sequence);
    commit(rt, "relist new", vec![root("a", 4)]);
    check_flags(
        store,
        &[
            ("a", 1, false, true),
            ("a", 2, false, true),
            ("a", 3, false, true),
            ("a", 4, true, false),
            ("fresh", 1, true, false),
        ],
    );
}
