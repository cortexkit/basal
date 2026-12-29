use super::*;

#[test]
fn restored_home_wait_is_a_retryable_location_refusal() {
    let (module, dir) = super::catalog_status_tests::fixture("restored-home-refusal");
    module
        .rt
        .store()
        .write(|tx| {
            tx.execute_batch(
                "INSERT INTO flows(flow_id,owner,state,disabled_by,created_at)
                 VALUES ('restore-copy','BASAL','disabled','operator:restore',1);
                 INSERT INTO meta VALUES ('restore.home.wait:BASAL','backup');",
            )?;
            Ok(())
        })
        .unwrap();
    let enable = module
        .handle(
            &Caller::Operator,
            "flow.enable",
            json!({"flow_id":"restore-copy"}),
        )
        .unwrap_err();
    let package = module.package_error(PackageError::Store(CoreError::RestoreHomePending));
    for error in [enable, package] {
        assert_eq!(error.code, "restore_pending");
        assert_eq!(error.detail, Some(json!({"retryable":true})));
        assert_eq!(error.message, "This Fonso's location is not yet confirmed.");
    }
    assert!(!module.rt.flow("restore-copy").unwrap().unwrap().enabled);
    drop(module);
    std::fs::remove_dir_all(dir).unwrap();
}
