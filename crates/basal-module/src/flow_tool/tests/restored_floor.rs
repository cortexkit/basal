use super::{Aft, Clock, MANIFEST, SCRIPT, head_context, json, start};
use std::sync::Arc;

#[test]
fn installing_a_removed_restored_pin_reports_that_it_stays_removed() {
    let dir = basal_testkit::harness::scratch("flow-restored-pin-stays-removed");
    let module = start(&dir, Arc::new(Aft::default()), Clock::system());
    let request = serde_json::from_value(json!({"name":"flow","arguments":{
        "action":"install","script_path":"flows/sample.js","manifest_path":"flows/sample.json"
    }}))
    .unwrap();
    let install = || module.flow_tool(&head_context(), &request);
    install().unwrap();
    let flow = "head-read-fixture";
    let hash = basal_core::ids::code_hash(SCRIPT, MANIFEST);
    module
        .rt
        .approve(flow, 1, &hash, "fixture-approval")
        .unwrap();
    module.rt.uninstall_flow(flow).unwrap();
    // Model a removed restored row whose historical approval has already
    // been demoted by a local Resume reservation.
    module.rt.store().write(|tx| {
        tx.execute_batch(
            "INSERT INTO restored_customs (flow_id,version,code_hash,origin)
                 SELECT flow_id,version,code_hash,'another_computer' FROM installs WHERE flow_id='head-read-fixture';
             UPDATE flows SET approved_version=NULL WHERE flow_id='head-read-fixture';
             UPDATE installs SET state='validated',approved_at=NULL,approval_ref=NULL,approval_kind=NULL
                 WHERE flow_id='head-read-fixture';",
        )?;
        Ok(())
    }).unwrap();
    let error = install().unwrap_err();
    assert_eq!(error.code, "not_permitted");
    assert_eq!(error.message, crate::ops::STAYS_REMOVED_NOTE);
    drop(module);
    std::fs::remove_dir_all(dir).unwrap();
}
