use super::{Caller, Options, agent, dry_run, events_manifest, fixture, install, json};

#[test]
fn restored_pin_can_be_captured_but_copied_approvals_cannot_run_live() {
    let f = fixture("dry-restored-custom", Options::default());
    let owner = agent("SYNAPSE");
    let flow = "dry-restored-custom";
    for version in 1..=4 {
        let mut manifest = events_manifest(flow);
        manifest["version"] = json!(version);
        if version > 1 {
            manifest["changes"] = json!("Change the preview result.");
        }
        install(
            &f,
            &owner,
            &format!(
                "await ops.call('mock','echo',{{n:{version}}}).catch(() => null); return {version};"
            ),
            &manifest,
        );
    }
    f.module.rt.store().write(|tx| {
        tx.execute_batch(
            "UPDATE flows SET owner='SYNAPSE',approved_version=NULL,state='disabled',
                    disabled_by='operator:restore' WHERE flow_id='dry-restored-custom';
             UPDATE installs SET state='superseded',approved_at=1,approval_ref='older-approval'
                 WHERE flow_id='dry-restored-custom' AND version=1;
             UPDATE installs SET state='approved',approved_at=2,approval_ref='copied-approval'
                 WHERE flow_id='dry-restored-custom' AND version=3;
             INSERT INTO restored_customs (flow_id,version,code_hash,origin)
                 SELECT flow_id,version,code_hash,'another_computer' FROM installs WHERE flow_id='dry-restored-custom' AND version=3;",
        )?;
        Ok(())
    }).unwrap();
    let preview = |caller, mode, version: Option<u32>| {
        let mut params = json!({"flow_id":flow, "mode":mode, "trigger":{"kind":"synthetic"}});
        if let Some(version) = version {
            params["version"] = json!(version);
        }
        dry_run(&f, caller, params)
    };
    for demote in [false, true] {
        if demote {
            f.module.rt.store().write(|tx| {
                tx.execute(
                    "UPDATE installs SET state='validated',approved_at=NULL,approval_ref=NULL WHERE flow_id=?1 AND version=3", [flow],
                )?;
                Ok(())
            }).unwrap();
        }
        let sends = f.mock.total_sends();
        for version in [None, Some(3), Some(1)] {
            let live = preview(&Caller::Operator, "live", version);
            assert!(
                matches!(live, Err(error) if error.starts_with("not_permitted:")),
                "live preview must refuse copied approval before running version {version:?}"
            );
            let capture = preview(&owner, "capture", version).unwrap();
            assert_eq!(capture["runs"][0]["result"], version.unwrap_or(3));
        }
        assert_eq!(f.mock.total_sends(), sends);
        for version in [2, 4] {
            let control = preview(&Caller::Operator, "live", Some(version)).unwrap();
            assert_eq!(control["runs"][0]["result"], version);
        }
        assert_eq!(f.mock.total_sends(), sends + 2);
    }
}
