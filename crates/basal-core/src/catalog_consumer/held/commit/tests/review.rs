use super::*;
use crate::CoreError;

fn installed(rt: &Runtime, package: &str, item_id: &str) -> bool {
    rt.catalog_package_installed(package, item_id).unwrap()
}

fn assert_no_history(rt: &Runtime, candidate: Root) {
    let prepared = rt.prepare_catalog_root(candidate).unwrap();
    let review = rt.review_catalog_root(&prepared).unwrap();
    assert!(review.previous.is_none());
    assert!(review.update.is_none());
    assert!(!review.asks_nothing_new);
}

#[test]
fn copied_and_withdrawn_rows_do_not_supply_review_history_but_display_as_present() {
    let f = fixture();
    let rt = &f.rt;
    let unchanged = snapshot(rt.store(), true);
    assert!(!installed(rt, "example--a", "@example/a"));
    assert_no_history(rt, root("a", 2));

    f.catalog.set_module_missing(CORE_MODULE, true);
    assert!(!installed(rt, "example--a", "@example/a"));
    assert!(matches!(
        rt.prepare_catalog_root(root("a", 1)),
        Err(Error::Transient(_))
    ));
    assert!(rt.prepare_present_catalog_root(root("a", 1)).is_ok());
    assert_eq!(snapshot(rt.store(), true), unchanged);
    f.catalog.set_module_missing(CORE_MODULE, false);

    apply(rt, "G", true, vec![root("a", 2)], false);
    assert!(installed(rt, "example--a", "nomatch"));
    assert!(installed(rt, "nomatch", "@example/a"));
    apply(rt, "H", true, vec![], false);
    assert_selection(rt.store(), "H", &[], &["example--a", "example--b"]);
    let unchanged = snapshot(rt.store(), true);
    assert!(!installed(rt, "example--a", "@example/a"));
    assert_no_history(rt, root("a", 3));

    f.catalog.set_module_missing(CORE_MODULE, true);
    assert!(rt.prepare_present_catalog_root(root("a", 2)).is_ok());
    let mut mismatch = root("a", 2);
    mismatch.script = "return 'different';".into();
    assert!(matches!(
        rt.prepare_present_catalog_root(mismatch),
        Err(Error::Content { field, .. }) if field == "status"
    ));
    assert_eq!(snapshot(rt.store(), true), unchanged);
}

#[test]
fn copied_candidate_cannot_hide_observed_growth_against_confirmed_version() {
    let f = catalog_runtime();
    let rt = &f.rt;
    let copied = rt.prepare_catalog_root(root("a", 3)).unwrap();
    assert!(matches!(
        rt.commit_catalog_generation(0, "copied", &[copied], &[])
            .unwrap(),
        Commit::Applied { .. }
    ));
    prepare(rt.store(), INPUTS).unwrap();
    apply(rt, "G", true, vec![root("a", 2)], false);
    assert_selection(rt.store(), "G", &["example--a"], &[]);
    let unchanged = snapshot(rt.store(), true);

    // Both stored versions observed a query. The operation has since become a
    // mutation, which must be shown rather than using the copied observation.
    f.catalog.set_op(
        CORE_MODULE,
        "board.read",
        OpDecl {
            kind: Some(OpKind::Mutate),
            cause_echo: false,
            shell_capable: false,
        },
    );
    let prepared = rt.prepare_catalog_root(root("a", 3)).unwrap();
    let review = rt.review_catalog_root(&prepared).unwrap();
    assert_eq!(
        review.previous,
        Some((root("a", 2).manifest, root("a", 2).script))
    );
    let update = review.update.unwrap();
    assert!(update.wider);
    assert_eq!(update.growth.len(), 1);
    assert_eq!(update.growth[0].kind, "op_mutate");
    assert_eq!(update.growth[0].item, format!("{CORE_MODULE}.board.read"));
    assert!(!review.asks_nothing_new);
    assert_eq!(snapshot(rt.store(), true), unchanged);
}

#[test]
fn no_growth_needs_current_confirmation_and_can_reuse_a_committed_observation() {
    let f = fixture();
    let rt = &f.rt;
    let store = rt.store();
    apply(rt, "G", false, vec![root("a", 1)], false);
    let candidate = rt.prepare_catalog_root(root("a", 2)).unwrap();
    let review = rt.review_catalog_root(&candidate).unwrap();
    assert!(!review.update.unwrap().wider);
    assert!(!review.asks_nothing_new);

    let (active, _) = apply(rt, "H", true, vec![root("a", 2), root("b", 2)], false);
    let unchanged = snapshot(store, true);
    f.catalog.set_module_missing(CORE_MODULE, true);
    let candidate = rt.prepare_catalog_root(root("a", 1)).unwrap();
    assert!(candidate.observed.is_none());
    assert!(rt.review_catalog_root(&candidate).unwrap().asks_nothing_new);

    store.mark_held_catalog_evidence_unsaved();
    assert!(!rt.review_catalog_root(&candidate).unwrap().asks_nothing_new);
    assert_eq!(snapshot(store, true), unchanged);

    let value = reply("H", true, &[root("a", 2), root("b", 2)]);
    save(store, &active, &GenerationEvidence::decode(&value));
    assert!(rt.review_catalog_root(&candidate).unwrap().asks_nothing_new);

    // The marker is well formed, but a different selected row no longer
    // matches the evidence. The generation cannot confirm even the intact row.
    exec(
        store,
        "UPDATE catalog_installs SET incarnation='different' WHERE package='example--b' AND version=2",
    );
    assert!(!rt.review_catalog_root(&candidate).unwrap().asks_nothing_new);
}

#[test]
fn review_rejects_a_stale_marker_after_valid_preflight() {
    let f = fixture();
    let rt = &f.rt;
    let store = rt.store();
    apply(rt, "G", true, vec![root("a", 1)], false);
    let older: String = store
        .read(|conn| {
            Ok(conn.query_row(
                "SELECT value FROM meta WHERE key='restore.catalog'",
                [],
                |row| row.get(0),
            )?)
        })
        .unwrap();

    apply(rt, "H", true, vec![root("a", 2)], false);
    assert!(store.held_catalog_progress().unwrap().is_some());
    let candidate = rt.prepare_catalog_root(root("a", 3)).unwrap();
    assert!(rt.review_catalog_root(&candidate).unwrap().asks_nothing_new);
    store
        .write(|tx| {
            tx.execute(
                "UPDATE meta SET value=?1 WHERE key='restore.catalog'",
                [&older],
            )?;
            Ok(())
        })
        .unwrap();
    let unchanged = snapshot(store, true);
    assert!(matches!(store.restore_hold(), RestoreHold::Held(_)));
    assert!(matches!(
        rt.catalog_package_installed("example--a", "@example/a"),
        Err(Error::Store(CoreError::Unavailable(_)))
    ));
    assert!(matches!(
        rt.prepare_catalog_root(root("a", 3)),
        Err(Error::Store(CoreError::Unavailable(_)))
    ));
    assert!(matches!(
        rt.prepare_present_catalog_root(root("a", 2)),
        Err(Error::Store(CoreError::Unavailable(_)))
    ));
    assert!(matches!(
        rt.review_catalog_root(&candidate),
        Err(Error::Store(CoreError::Unavailable(_)))
    ));
    assert_eq!(snapshot(store, true), unchanged);
}

#[test]
fn ordinary_review_still_uses_installed_history_without_restore_evidence() {
    let f = catalog_runtime();
    let rt = &f.rt;
    let installed_v1 = rt.prepare_catalog_root(root("a", 1)).unwrap();
    assert!(matches!(
        rt.commit_catalog_generation(0, "ordinary", &[installed_v1], &[])
            .unwrap(),
        Commit::Applied { .. }
    ));
    exec(
        rt.store(),
        "INSERT INTO meta(key,value) VALUES ('restore.catalog','not JSON')",
    );
    let unchanged = snapshot(rt.store(), true);
    assert!(installed(rt, "example--a", "@example/a"));
    let candidate = rt.prepare_catalog_root(root("a", 2)).unwrap();
    let review = rt.review_catalog_root(&candidate).unwrap();
    assert_eq!(
        review.previous,
        Some((root("a", 1).manifest, root("a", 1).script))
    );
    assert!(!review.update.unwrap().wider);
    assert!(review.asks_nothing_new);
    assert_eq!(snapshot(rt.store(), true), unchanged);
}
