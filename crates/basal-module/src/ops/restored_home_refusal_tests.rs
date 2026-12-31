use super::*;

#[test]
fn restored_home_wait_omits_resume_and_explains_the_enable_refusal() {
    let (module, dir) = super::catalog_status_tests::fixture("restored-home-refusal");
    module
        .rt
        .store()
        .write(|tx| {
            tx.execute_batch(
                "INSERT INTO flows(flow_id,owner,state,approved_version,disabled_by,created_at)
                 VALUES ('restore-copy','BASAL','disabled',1,'operator:restore',1);
                 INSERT INTO meta VALUES ('restore.home.wait:BASAL','backup');",
            )?;
            Ok(())
        })
        .unwrap();
    let details = module
        .handle(
            &Caller::Operator,
            "flow.details",
            json!({"flow_id":"restore-copy"}),
        )
        .unwrap();
    assert_eq!(details["allowed_actions"], json!(["uninstall"]));
    let disabled = &details["disabled"];
    assert_eq!(disabled["by"], "restore");
    assert_eq!(
        disabled["reason"],
        "Automations can't confirm that this Fonso lives on this computer, so this automation stays off."
    );
    assert_eq!(
        disabled["causes"],
        json!([{"code":"restore_home_unconfirmed","group":"wait"}])
    );
    let enable = module
        .handle(
            &Caller::Operator,
            "flow.enable",
            json!({"flow_id":"restore-copy"}),
        )
        .unwrap_err();
    let package = module.package_error(PackageError::Store(CoreError::RestoreHomePending));
    assert_eq!(enable.code, "restore_pending");
    assert_eq!(enable.message, disabled["reason"].as_str().unwrap());
    assert_eq!(
        enable.detail,
        Some(
            json!({"retryable":true,"causes":[{"code":"restore_home_unconfirmed","group":"wait","started":"no"}]})
        )
    );
    assert_eq!(package.code, "restore_pending");
    assert_eq!(package.detail, Some(json!({"retryable":true})));
    assert_eq!(
        package.message,
        "This Fonso's location is not yet confirmed."
    );
    assert!(!module.rt.flow("restore-copy").unwrap().unwrap().enabled);
    drop(module);
    std::fs::remove_dir_all(dir).unwrap();
}
