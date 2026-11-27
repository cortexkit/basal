use basal_core::{Config, InstallGate, InstallRequest, NoHooks, RunState, Runtime, Store};
use basal_proto::JsonText;
use basal_testkit::harness::{World, test_manifest};
use std::sync::Arc;

/// A flow with no provider routes still gets the parent’s local primitives.
#[test]
fn local_primitives_need_no_provider_scope() {
    let world = World::new("local-primitives-scope");
    let rt = {
        let runtime = Runtime::new(
            Arc::new(Store::open(world.store_path(), world.durability).unwrap()),
            Arc::new(world.mock.clone()),
            Arc::new(world.catalog.clone()),
            Arc::new(NoHooks),
            Some(world.source.clone()),
            Config {
                install_gate: InstallGate::Core,
                ..Config::default()
            },
        )
        .expect("runtime startup");
        runtime.retain_detail_for_test().expect("rig inspection");
        runtime
    };
    let installed = rt
        .install(&InstallRequest {
            script: "await kv.set('n', 1); const n = await kv.get('n'); \
                     const t = Date.now(); const r = Math.random(); \
                     return {n, clock: typeof t, random: typeof r};"
                .into(),
            manifest: test_manifest().to_string(),
            author: "operator".into(),
            loop_override: false,
        })
        .unwrap();
    rt.approve("flow-test", 1, &installed.code_hash, "approval")
        .unwrap();
    // The run has a local head slot but no provider route.
    rt.set_test_flow_head_ready("flow-test", 1, true);
    let run = rt
        .admit_trigger("flow-test", "local", JsonText::null())
        .unwrap()
        .run_id()
        .unwrap()
        .to_owned();
    rt.resume(&run).unwrap();
    rt.quiesce();
    let ran = rt.run(&run).unwrap();
    assert_eq!(ran.state, RunState::Succeeded, "{:?}", ran.result);
    let result: serde_json::Value = serde_json::from_str(ran.result.as_ref().unwrap()).unwrap();
    assert_eq!(result["n"], 1);
    assert_eq!(result["clock"], "number");
    assert_eq!(result["random"], "number");
    assert_eq!(world.mock.total_sends(), 0);
}
